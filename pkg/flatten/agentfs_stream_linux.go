//go:build linux

package flatten

import (
	"archive/tar"
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	erofs "github.com/kuasar-sandbox/go-erofs"
	"github.com/opencontainers/umoci/oci/layer"
	"golang.org/x/sys/unix"
)

const (
	agentFSBlockSize     = 4096
	agentFSWriteBufBytes = 4 << 20
)

var agentFSTmpSeq atomic.Uint64

// AgentFSLayerEntry is a single normalized tar entry recorded in the CAS layer manifest.
type AgentFSLayerEntry struct {
	Path       string `json:"p"`
	Type       byte   `json:"t"` // tar.TypeReg, tar.TypeDir, tar.TypeSymlink, tar.TypeLink, etc.
	Mode       int64  `json:"m"`
	UID        uint32 `json:"u,omitempty"`
	GID        uint32 `json:"g,omitempty"`
	Size       uint64 `json:"s,omitempty"`
	Mtime      int64  `json:"mt,omitempty"`
	RdevMajor  uint32 `json:"maj,omitempty"`
	RdevMinor  uint32 `json:"min,omitempty"`
	Linkname   string `json:"l,omitempty"`
	DataOffset uint64 `json:"off,omitempty"` // 4 KiB-aligned byte offset in layer.data
	DataBlocks uint64 `json:"blk,omitempty"` // number of 4 KiB blocks in layer.data
	FileSHA256 string `json:"h,omitempty"`   // SHA-256 of 4 KiB-padded payload for O(1) whole-file dedup
}

// AgentFSLayerMeta is the immutable metadata manifest for one cached OCI layer.
type AgentFSLayerMeta struct {
	Digest            string              `json:"digest"`
	DiffID            string              `json:"diff_id"`
	CompressedBytes   int64               `json:"compressed_bytes"`
	UncompressedBytes int64               `json:"uncompressed_bytes"`
	MetadataBytes     int64               `json:"metadata_bytes"`
	DataFileBytes     uint64              `json:"data_file_bytes"`
	Entries           []AgentFSLayerEntry `json:"entries"`
}

// AgentFSLayerSpec describes one OCI layer input for streaming flatten.
type AgentFSLayerSpec struct {
	Digest     string                                       // e.g. "sha256:..."
	DiffID     string                                       // optional expected uncompressed tar sha256:... digest
	BlobPath   string                                       // path to local OCI blob file (gzipped or raw tar)
	Open       func(context.Context) (io.ReadCloser, error) // optional streaming opener (takes precedence over BlobPath)
	Compressed bool                                         // auto-detected from gzip magic if false and blob starts with 0x1f 0x8b
	Layer      *LayerInput                                  // optional full descriptor-verified LayerInput (supports gzip/zstd/plain, size, digest, limits)
	Limits     LayerLimits                                  // optional per-layer decode/metadata limits
}

// AgentFSStreamOptions configures the streaming AgentFS-to-EROFS flattener.
type AgentFSStreamOptions struct {
	// CASDir is the shared content-addressed layer cache directory (flock single-flight).
	CASDir string
	// DedupBlocks enables 4 KiB content-hash deduplication across files when emitting EROFS.
	// Deprecated in favor of DedupUnitBytes (if DedupBlocks is true and DedupUnitBytes == 0, uses 4096).
	DedupBlocks bool
	// DedupUnitBytes sets the fixed extent granularity for intra-EROFS SHA-256 dedup
	// (e.g., 0=off, 4096=4KiB, 16384=16KiB, 65536=64KiB, 131072=128KiB). Must be a multiple of 4096.
	DedupUnitBytes uint64
	// FileLevelDedup deduplicates identical whole regular files without ever fragmenting
	// a file across scattered physical blocks (preserves sequential read & FastCDC locality).
	FileLevelDedup bool
	// TieredDedup combines whole-file O(1) dedup for small files (<= DedupUnitBytes,
	// using precomputed FileSHA256 with zero extra reads) with parallel fixed-stride
	// dedup (DedupUnitBytes, e.g. 16K/64K/1M) for large files (> DedupUnitBytes).
	TieredDedup bool
	// HybridDedup checks whole-file O(1) FileSHA256 FIRST for ALL files (both small
	// and large); on a whole-file hit, it reuses the contiguous blocks with zero extra
	// reads or hashing. Only on a whole-file miss for large files (> DedupUnitBytes)
	// does it fall through to parallel fixed-stride dedup (or zero-block dedup if
	// ZeroBlockOnly is set).
	HybridDedup bool
	// ZeroBlockOnly, when combined with HybridDedup, only deduplicates all-zero 4 KiB
	// blocks inside whole-file-missed large files (no SHA-256 on large files).
	ZeroBlockOnly bool
	// BuildTimeSec / BuildTimeNsec fix deterministic EROFS timestamps.
	BuildTimeSec  uint64
	BuildTimeNsec uint32
}

// AgentFSStreamStats captures timing and deduplication metrics for a streaming flatten run.
type AgentFSStreamStats struct {
	LayersTotal       int           `json:"layers_total"`
	LayersCacheHit    int           `json:"layers_cache_hit"`
	LayersCacheMiss   int           `json:"layers_cache_miss"`
	CompressedBytes   int64         `json:"compressed_bytes"`
	UncompressedBytes int64         `json:"uncompressed_bytes"`
	CASDataBytes      uint64        `json:"cas_data_bytes"`
	MergedEntries     int           `json:"merged_entries"`
	MergedRegular     int           `json:"merged_regular"`
	EROFSBytes        uint64        `json:"erofs_bytes"`
	DataBlocks        uint64        `json:"data_blocks"`
	DedupBlocksSaved  uint64        `json:"dedup_blocks_saved"`
	IngestDuration    time.Duration `json:"ingest_ns"`
	MergeDuration     time.Duration `json:"merge_ns"`
	EmitDuration      time.Duration `json:"emit_ns"`
	TotalDuration     time.Duration `json:"total_ns"`
}

// AgentFSLayerCAS manages cross-process and in-process flock single-flight layer caching.
type AgentFSLayerCAS struct {
	root    string
	mu      sync.Mutex
	inProc  map[string]*sync.Mutex
	memMeta sync.Map // digestKey -> *AgentFSLayerMeta
}

// OpenAgentFSLayerCAS opens or initializes a shared layer CAS directory.
func OpenAgentFSLayerCAS(dir string) (*AgentFSLayerCAS, error) {
	if dir == "" {
		return nil, errors.New("agentfs cas: empty directory")
	}
	if err := os.MkdirAll(filepath.Join(dir, "layers"), 0755); err != nil {
		return nil, fmt.Errorf("agentfs cas: mkdir: %w", err)
	}
	return &AgentFSLayerCAS{
		root:   dir,
		inProc: make(map[string]*sync.Mutex),
	}, nil
}

func (c *AgentFSLayerCAS) procLock(key string) *sync.Mutex {
	c.mu.Lock()
	defer c.mu.Unlock()
	m, ok := c.inProc[key]
	if !ok {
		m = &sync.Mutex{}
		c.inProc[key] = m
	}
	return m
}

func (c *AgentFSLayerCAS) layerDir(key string) string {
	return filepath.Join(c.root, "layers", key)
}

func (c *AgentFSLayerCAS) dataPath(key string) string {
	return filepath.Join(c.layerDir(key), "layer.data")
}

func (c *AgentFSLayerCAS) metaPath(key string) string {
	return filepath.Join(c.layerDir(key), "layer.meta.json")
}

func validateCachedLayerMeta(spec AgentFSLayerSpec, meta *AgentFSLayerMeta) error {
	if meta.Digest != spec.Digest {
		return fmt.Errorf("agentfs cas: digest mismatch: got %s, want %s", meta.Digest, spec.Digest)
	}
	if spec.Layer != nil {
		if meta.CompressedBytes != spec.Layer.Size {
			return fmt.Errorf("flatten: compressed layer size %d, want %d", meta.CompressedBytes, spec.Layer.Size)
		}
		if meta.DiffID != spec.Layer.DiffID {
			return fmt.Errorf("flatten: decoded layer digest mismatch: got %s, want %s", meta.DiffID, spec.Layer.DiffID)
		}
	} else if spec.DiffID != "" && meta.DiffID != spec.DiffID {
		return fmt.Errorf("agentfs cas: layer %s DiffID mismatch: got %s want %s", spec.Digest, meta.DiffID, spec.DiffID)
	}
	limits, err := spec.Limits.normalized()
	if err != nil {
		return err
	}
	if limits.MetadataBytes > 0 && meta.MetadataBytes > limits.MetadataBytes {
		return errors.New("flatten: layer metadata budget exceeded")
	}
	if meta.UncompressedBytes > limits.DecodedBytes {
		return fmt.Errorf("flatten: decoded layer byte limit exceeded")
	}
	return nil
}

// EnsureLayer ingests an OCI layer blob once using flock single-flight and returns its metadata and hit status.
func (c *AgentFSLayerCAS) EnsureLayer(ctx context.Context, spec AgentFSLayerSpec) (*AgentFSLayerMeta, string, bool, error) {
	if err := ctx.Err(); err != nil {
		return nil, "", false, err
	}
	if spec.Layer != nil {
		if err := spec.Layer.validate(); err != nil {
			return nil, "", false, err
		}
		if spec.Digest != "" && spec.Digest != spec.Layer.Digest || spec.DiffID != "" && spec.DiffID != spec.Layer.DiffID {
			return nil, "", false, errors.New("agentfs cas: conflicting layer identities")
		}
		spec.Digest = spec.Layer.Digest
	}
	if !sha256Identity(spec.Digest) {
		return nil, "", false, errors.New("agentfs cas: expected a SHA-256 layer digest")
	}
	// Older entries lack the metadata charge and may predate input verification.
	key := "v2-" + strings.TrimPrefix(spec.Digest, "sha256:")
	if v, ok := c.memMeta.Load(key); ok {
		if _, err := os.Stat(c.dataPath(key)); err == nil {
			m := v.(*AgentFSLayerMeta)
			if err := validateCachedLayerMeta(spec, m); err != nil {
				return nil, "", false, err
			}
			return m, c.dataPath(key), true, nil
		}
	}

	// Fast check on disk before taking flock.
	if meta, err := loadLayerMeta(c.metaPath(key)); err == nil {
		if _, err := os.Stat(c.dataPath(key)); err == nil {
			if err := validateCachedLayerMeta(spec, meta); err != nil {
				return nil, "", false, err
			}
			c.memMeta.Store(key, meta)
			return meta, c.dataPath(key), true, nil
		}
	}

	// In-process + cross-process flock single-flight per layer digest.
	pm := c.procLock(key)
	pm.Lock()
	defer pm.Unlock()

	lockPath := filepath.Join(c.root, "layers", key+".lock")
	lf, err := os.OpenFile(lockPath, os.O_CREATE|os.O_RDWR, 0644)
	if err != nil {
		return nil, "", false, fmt.Errorf("agentfs cas: open lock: %w", err)
	}
	defer lf.Close()
	if err := unix.Flock(int(lf.Fd()), unix.LOCK_EX); err != nil {
		return nil, "", false, fmt.Errorf("agentfs cas: flock: %w", err)
	}
	defer unix.Flock(int(lf.Fd()), unix.LOCK_UN)

	// Re-check after acquiring single-flight lock (another worker may have finished).
	if meta, err := loadLayerMeta(c.metaPath(key)); err == nil {
		if _, err := os.Stat(c.dataPath(key)); err == nil {
			if err := validateCachedLayerMeta(spec, meta); err != nil {
				return nil, "", false, err
			}
			c.memMeta.Store(key, meta)
			return meta, c.dataPath(key), true, nil
		}
	}

	meta, err := c.ingestLayerLocked(ctx, key, spec)
	if err != nil {
		return nil, "", false, err
	}
	c.memMeta.Store(key, meta)
	return meta, c.dataPath(key), false, nil
}

func loadLayerMeta(p string) (*AgentFSLayerMeta, error) {
	b, err := os.ReadFile(p)
	if err != nil {
		return nil, err
	}
	var m AgentFSLayerMeta
	if err := json.Unmarshal(b, &m); err != nil {
		return nil, err
	}
	return &m, nil
}

func (c *AgentFSLayerCAS) ingestLayerLocked(ctx context.Context, key string, spec AgentFSLayerSpec) (_ *AgentFSLayerMeta, retErr error) {
	limits, err := spec.Limits.normalized()
	if err != nil {
		return nil, err
	}

	metaUsed := int64(layerMetadataReserve)
	if limits.MetadataBytes > 0 && limits.MetadataBytes < metaUsed {
		return nil, errors.New("flatten: layer metadata budget must be at least 8 MiB")
	}

	var ls *layerStream
	if spec.Layer != nil {
		ls, err = openLayer(ctx, *spec.Layer, limits)
	} else {
		open := spec.Open
		if open == nil {
			open = func(context.Context) (io.ReadCloser, error) { return os.Open(spec.BlobPath) }
		}
		in := LayerInput{Digest: spec.Digest, DiffID: spec.DiffID, Size: -1, Open: open}
		ls, err = openLayerStream(ctx, in, limits, limits.DecodedBytes)
	}
	if err != nil {
		return nil, err
	}
	defer func() {
		if ls != nil {
			retErr = errors.Join(retErr, ls.Close())
		}
	}()
	tr := tar.NewReader(ls)
	compChecked, decChecked := ls.compressed, ls.decoded

	seq := agentFSTmpSeq.Add(1)
	tmpDir := filepath.Join(c.root, "layers", fmt.Sprintf(".tmp-%s-%d-%d", key, os.Getpid(), seq))
	if err := os.MkdirAll(tmpDir, 0755); err != nil {
		return nil, err
	}
	defer os.RemoveAll(tmpDir)

	dataFile, err := os.OpenFile(filepath.Join(tmpDir, "layer.data"), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0644)
	if err != nil {
		return nil, err
	}
	defer dataFile.Close()
	dw := bufio.NewWriterSize(dataFile, agentFSWriteBufBytes)

	var entries []AgentFSLayerEntry
	var curOff uint64
	var zeroPad [agentFSBlockSize]byte
	copyBuf := make([]byte, 256<<10)

	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		hdr, err := tr.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("agentfs cas: tar next: %w", err)
		}
		norm := strings.TrimPrefix(layer.CleanPath(hdr.Name), "/")
		if norm == "" || norm == "." {
			continue
		}
		tf := hdr.Typeflag
		if tf == tar.TypeRegA {
			tf = tar.TypeReg
		}
		if tf == tar.TypeXHeader || tf == tar.TypeXGlobalHeader || tf == tar.TypeGNULongName || tf == tar.TypeGNULongLink {
			continue
		}
		metaUsed += layerMetadataCharge(norm, hdr)
		if limits.MetadataBytes > 0 && metaUsed > limits.MetadataBytes {
			return nil, errors.New("flatten: layer metadata budget exceeded")
		}

		ent := AgentFSLayerEntry{
			Path:      norm,
			Type:      tf,
			Mode:      hdr.Mode,
			UID:       uint32(max(0, hdr.Uid)),
			GID:       uint32(max(0, hdr.Gid)),
			Mtime:     hdr.ModTime.Unix(),
			RdevMajor: uint32(max(0, hdr.Devmajor)),
			RdevMinor: uint32(max(0, hdr.Devminor)),
			Linkname:  hdr.Linkname,
		}
		if tf == tar.TypeLink {
			ent.Linkname = strings.TrimPrefix(layer.CleanPath(hdr.Linkname), "/")
		}
		if tf == tar.TypeReg && hdr.Size > 0 {
			ent.Size = uint64(hdr.Size)
			ent.DataOffset = curOff
			blocks := (ent.Size + agentFSBlockSize - 1) / agentFSBlockSize
			ent.DataBlocks = blocks

			fh := sha256.New()
			mw := io.MultiWriter(dw, fh)
			written, err := io.CopyBuffer(mw, tr, copyBuf)
			if err != nil {
				return nil, fmt.Errorf("agentfs cas: copy payload %s: %w", norm, err)
			}
			if uint64(written) != ent.Size {
				return nil, fmt.Errorf("agentfs cas: short payload %s: got %d want %d", norm, written, ent.Size)
			}
			rem := ent.Size % agentFSBlockSize
			if rem != 0 {
				pad := zeroPad[:agentFSBlockSize-rem]
				if _, err := mw.Write(pad); err != nil {
					return nil, err
				}
			}
			ent.FileSHA256 = hex.EncodeToString(fh.Sum(nil))
			curOff += blocks * agentFSBlockSize
		}
		entries = append(entries, ent)
	}

	// Drain trailing tar padding and compressed stream trailers, and verify sizes/digests.
	stream := ls
	ls = nil // finish owns Close and CompleteLayer, including on failure.
	if err := stream.finish(); err != nil {
		return nil, err
	}

	if err := dw.Flush(); err != nil {
		return nil, err
	}
	if err := unix.Fdatasync(int(dataFile.Fd())); err != nil {
		return nil, err
	}
	if err := dataFile.Close(); err != nil {
		return nil, err
	}

	gotCompDigest := "sha256:" + hex.EncodeToString(compChecked.h.Sum(nil))
	gotDiffID := "sha256:" + hex.EncodeToString(decChecked.h.Sum(nil))
	meta := &AgentFSLayerMeta{
		Digest:            gotCompDigest,
		DiffID:            gotDiffID,
		CompressedBytes:   compChecked.n,
		UncompressedBytes: decChecked.n,
		MetadataBytes:     metaUsed,
		DataFileBytes:     curOff,
		Entries:           entries,
	}
	metaBytes, err := json.Marshal(meta)
	if err != nil {
		return nil, err
	}
	if err := os.WriteFile(filepath.Join(tmpDir, "layer.meta.json"), metaBytes, 0644); err != nil {
		return nil, err
	}

	finalDir := c.layerDir(key)
	_ = os.RemoveAll(finalDir)
	if err := os.Rename(tmpDir, finalDir); err != nil {
		return nil, fmt.Errorf("agentfs cas: commit layer dir: %w", err)
	}
	return meta, nil
}

// --- Pure In-Memory Multi-Layer Semantic Merge ---

type memInode struct {
	entry           AgentFSLayerEntry
	layerIdx        int
	erofsIDAssigned bool
	erofsID         erofs.NodeID
}

type memNode struct {
	name     string
	entry    AgentFSLayerEntry
	layerIdx int
	inode    *memInode           // shared across hardlinks bound to the same inode
	children map[string]*memNode // non-nil for directories
}

func newMemDir(name string, mode int64, uid, gid uint32) *memNode {
	return &memNode{
		name: name,
		entry: AgentFSLayerEntry{
			Type: tar.TypeDir,
			Mode: mode,
			UID:  uid,
			GID:  gid,
		},
		children: make(map[string]*memNode),
	}
}

// Resolve all but the last component. Delay mkdir until symlink expansion is
// complete: a target such as missing/../real must not create "missing".
// A negative layer index is a read-only lookup (hardlink source or whiteout).
func resolveMemParent(root *memNode, name string, layerIdx int) (*memNode, string, error) {
	dir, leaf := path.Split(name)
	if dir == "" {
		return root, leaf, nil
	}
	type component struct {
		name string
		node *memNode
	}
	stack := []component{{node: root}}
	hops := 0
	for dir != "" {
		var seg string
		seg, dir, _ = strings.Cut(dir, "/")
		switch seg {
		case "", ".":
			continue
		case "..":
			if len(stack) > 1 {
				stack = stack[:len(stack)-1]
			}
			continue
		}
		var child *memNode
		if parent := stack[len(stack)-1].node; parent != nil {
			child = parent.children[seg]
		}
		// Hardlinks share the target inode, including a symlink's link text.
		if child != nil && child.inode != nil && child.inode.entry.Type == tar.TypeSymlink {
			// Match the traversal limit of umoci's SecureJoinVFS.
			if hops >= 255 {
				return nil, "", fmt.Errorf("agentfs merge: resolve %q: %w", name, unix.ELOOP)
			}
			hops++
			target := child.inode.entry.Linkname
			if strings.HasPrefix(target, "/") {
				stack = stack[:1]
			}
			dir = target + "/" + dir
			continue
		}
		if child != nil && child.entry.Type != tar.TypeDir {
			child = nil
		}
		stack = append(stack, component{name: seg, node: child})
	}
	parent := root
	for _, part := range stack[1:] {
		if part.node == nil {
			if layerIdx < 0 {
				return nil, leaf, os.ErrNotExist
			}
			part.node = newMemDir(part.name, 0755, 0, 0)
			parent.children[part.name] = part.node
		}
		// umoci records every ancestor of an extracted entry as an upper path.
		if layerIdx >= 0 {
			part.node.layerIdx = layerIdx
		}
		parent = part.node
	}
	return parent, leaf, nil
}

// A directory touched this layer can still contain lower-layer children.
func whiteoutMemChild(parent *memNode, name string, layerIdx int) {
	child := parent.children[name]
	if child == nil {
		return
	}
	if child.layerIdx < layerIdx {
		delete(parent.children, name)
		return
	}
	for k := range child.children {
		whiteoutMemChild(child, k, layerIdx)
	}
}

func mergeAgentFSLayers(metas []*AgentFSLayerMeta) (*memNode, error) {
	root := newMemDir("", 0755, 0, 0)
	for idx, meta := range metas {
		for _, ent := range meta.Entries {
			if target, whiteout := strings.CutPrefix(path.Base(ent.Path), ".wh."); whiteout {
				parent, name, err := resolveMemParent(root, ent.Path, -1)
				if errors.Is(err, os.ErrNotExist) {
					continue
				}
				if err != nil {
					return nil, err
				}
				if name == ".wh..wh..opq" {
					for k := range parent.children {
						whiteoutMemChild(parent, k, idx)
					}
				} else {
					whiteoutMemChild(parent, target, idx)
				}
				continue
			}
			parent, name, err := resolveMemParent(root, ent.Path, idx)
			if err != nil {
				return nil, err
			}
			if ent.Type == tar.TypeDir {
				d := parent.children[name]
				if d == nil || d.entry.Type != tar.TypeDir {
					d = newMemDir(name, ent.Mode, ent.UID, ent.GID)
					parent.children[name] = d
				}
				d.entry, d.layerIdx = ent, idx
				continue
			}
			var inode *memInode
			if ent.Type == tar.TypeLink {
				// Bind immediately, after unlinking the destination, as umoci
				// does. A later tar entry cannot supply or rebind this inode.
				delete(parent.children, name)
				src, leaf, err := resolveMemParent(root, ent.Linkname, -1)
				if err == nil {
					target := src.children[leaf]
					switch {
					case target == nil:
						err = os.ErrNotExist
					case target.inode == nil:
						err = unix.EISDIR
					default:
						inode = target.inode
					}
				}
				if err != nil {
					return nil, fmt.Errorf("agentfs merge: hardlink %q -> %q: %w", ent.Path, ent.Linkname, err)
				}
			} else {
				inode = &memInode{entry: ent, layerIdx: idx}
			}
			parent.children[name] = &memNode{name: name, entry: ent, layerIdx: idx, inode: inode}
		}
	}
	return root, nil
}

func tarEntryToEROFSNode(e AgentFSLayerEntry) erofs.Node {
	mode := fs.FileMode(e.Mode & 0777)
	if e.Mode&04000 != 0 {
		mode |= fs.ModeSetuid
	}
	if e.Mode&02000 != 0 {
		mode |= fs.ModeSetgid
	}
	if e.Mode&01000 != 0 {
		mode |= fs.ModeSticky
	}
	switch e.Type {
	case tar.TypeDir:
		mode |= fs.ModeDir
	case tar.TypeSymlink:
		mode |= fs.ModeSymlink
	case tar.TypeFifo:
		mode |= fs.ModeNamedPipe
	case tar.TypeChar:
		mode |= fs.ModeDevice | fs.ModeCharDevice
	case tar.TypeBlock:
		mode |= fs.ModeDevice
	case tar.TypeReg, tar.TypeRegA, tar.TypeLink:
		// regular file
	default:
		mode |= fs.ModeIrregular
	}
	n := erofs.Node{
		Mode: mode,
		UID:  e.UID,
		GID:  e.GID,
	}
	if e.Type == tar.TypeReg || e.Type == tar.TypeRegA {
		n.Size = e.Size
	}
	if e.Type == tar.TypeSymlink {
		n.LinkTarget = e.Linkname
	}
	if e.Type == tar.TypeChar || e.Type == tar.TypeBlock {
		n.Rdev = (e.RdevMinor & 0xff) | (e.RdevMajor << 8) | ((e.RdevMinor & 0xfffff00) << 12)
	}
	return n
}

type blockExtentCopy struct {
	layerIdx int
	srcOff   int64
	dstBlock uint64
	length   int64
}

// FlattenStreamingEROFS streams OCI layers through the flock single-flight CAS,
// merges them purely in memory (zero host POSIX unpack), and emits a standard
// single-device Linux EROFS image via go-erofs LayoutBuilder.
func FlattenStreamingEROFS(ctx context.Context, cas *AgentFSLayerCAS, layers []AgentFSLayerSpec, outPath string, opts AgentFSStreamOptions) (*AgentFSStreamStats, error) {
	tStart := time.Now()
	if cas == nil {
		var err error
		cas, err = OpenAgentFSLayerCAS(opts.CASDir)
		if err != nil {
			return nil, err
		}
	}

	stats := &AgentFSStreamStats{LayersTotal: len(layers)}

	// 1. Ingest layers in parallel through flock single-flight CAS.
	tIngest := time.Now()
	metas := make([]*AgentFSLayerMeta, len(layers))
	dataPaths := make([]string, len(layers))
	hits := make([]bool, len(layers))
	errs := make([]error, len(layers))

	var wg sync.WaitGroup
	for i, spec := range layers {
		wg.Add(1)
		go func(idx int, s AgentFSLayerSpec) {
			defer wg.Done()
			m, dp, hit, err := cas.EnsureLayer(ctx, s)
			metas[idx] = m
			dataPaths[idx] = dp
			hits[idx] = hit
			errs[idx] = err
		}(i, spec)
	}
	wg.Wait()

	for i, err := range errs {
		if err != nil {
			return nil, fmt.Errorf("agentfs stream: layer %d (%s): %w", i, layers[i].Digest, err)
		}
		if hits[i] {
			stats.LayersCacheHit++
		} else {
			stats.LayersCacheMiss++
		}
		stats.CompressedBytes += metas[i].CompressedBytes
		stats.UncompressedBytes += metas[i].UncompressedBytes
		stats.CASDataBytes += metas[i].DataFileBytes
	}
	stats.IngestDuration = time.Since(tIngest)

	// 2. Pure in-memory multi-layer semantic merge (overrides, whiteouts, hardlinks).
	tMerge := time.Now()
	root, err := mergeAgentFSLayers(metas)
	if err != nil {
		return nil, err
	}
	stats.MergeDuration = time.Since(tMerge)

	// 3. Emit standard EROFS via go-erofs LayoutBuilder directly from CAS layer.data files.
	tEmit := time.Now()
	layerFiles := make([]*os.File, len(dataPaths))
	for i, dp := range dataPaths {
		f, err := os.Open(dp)
		if err != nil {
			for j := 0; j < i; j++ {
				_ = layerFiles[j].Close()
			}
			return nil, err
		}
		layerFiles[i] = f
	}
	defer func() {
		for _, f := range layerFiles {
			if f != nil {
				_ = f.Close()
			}
		}
	}()

	rootEROFS := erofs.Node{Mode: fs.ModeDir | 0755, UID: 0, GID: 0}
	builder, err := erofs.NewLayoutBuilder(rootEROFS, erofs.LayoutOptions{
		BlockSize:     agentFSBlockSize,
		BuildTime:     opts.BuildTimeSec,
		BuildTimeNS:   opts.BuildTimeNsec,
		MemoryLimit:   256 << 20, // 256 MiB
		MetadataLimit: 256 << 20, // 256 MiB
	})
	if err != nil {
		return nil, fmt.Errorf("agentfs stream: new layout builder: %w", err)
	}
	defer builder.Close()

	dedupUnit := opts.DedupUnitBytes
	if dedupUnit == 0 && opts.DedupBlocks {
		dedupUnit = agentFSBlockSize
	}
	if dedupUnit > 0 && dedupUnit%agentFSBlockSize != 0 {
		return nil, fmt.Errorf("agentfs stream: DedupUnitBytes %d must be a multiple of 4096", dedupUnit)
	}
	dedupUnitBlocks := dedupUnit / agentFSBlockSize

	type fileDedupKey struct {
		blocks uint64
		hash   string
	}
	var nextBlock uint64
	var copies []blockExtentCopy
	var dedupMap map[[32]byte]uint64
	var blockBuf []byte
	var fileDedupMap map[fileDedupKey]uint64
	if dedupUnit > 0 {
		dedupMap = make(map[[32]byte]uint64, 65536)
		// 1 MiB batched read buffer (aligned to dedupUnit) to eliminate per-block pread syscalls.
		batchBytes := uint64(1 << 20)
		if dedupUnit > batchBytes {
			batchBytes = dedupUnit
		}
		batchBytes = (batchBytes / dedupUnit) * dedupUnit
		blockBuf = make([]byte, batchBytes)
	}
	if opts.FileLevelDedup || opts.TieredDedup || opts.HybridDedup {
		fileDedupMap = make(map[fileDedupKey]uint64, 16384)
	}
	var zeroBlockIdx uint64
	hasZeroBlock := false
	isAllZero4K := func(b []byte) bool {
		for i := 0; i < len(b); i += 8 {
			if binary.LittleEndian.Uint64(b[i:i+8]) != 0 {
				return false
			}
		}
		return true
	}
	if opts.HybridDedup && opts.ZeroBlockOnly && len(blockBuf) == 0 {
		blockBuf = make([]byte, 1<<20)
	}

	addContiguousBlocks := func(id erofs.NodeID, startBlk, blocks uint64) error {
		rem := blocks
		cur := startBlk
		for rem > 0 {
			chunk := min(rem, uint64(65535))
			if err := builder.AddBlocks(id, cur, uint16(chunk)); err != nil {
				return err
			}
			cur += chunk
			rem -= chunk
		}
		return nil
	}

	// Parallel batch hasher for fixed-unit dedup (up to 8 workers).
	maxUnitsPerBatch := 1
	if dedupUnit > 0 {
		maxUnitsPerBatch = len(blockBuf) / int(dedupUnit)
	}
	batchSums := make([][32]byte, maxUnitsPerBatch)
	hashUnitsParallel := func(buf []byte, nUnits int) {
		if nUnits <= 4 {
			for u := 0; u < nUnits; u++ {
				s := u * int(dedupUnit)
				batchSums[u] = sha256.Sum256(buf[s : s+int(dedupUnit)])
			}
			return
		}
		workers := min(8, nUnits)
		var hwg sync.WaitGroup
		per := (nUnits + workers - 1) / workers
		for w := 0; w < workers; w++ {
			lo := w * per
			hi := min(lo+per, nUnits)
			if lo >= hi {
				break
			}
			hwg.Add(1)
			go func(start, end int) {
				defer hwg.Done()
				for u := start; u < end; u++ {
					s := u * int(dedupUnit)
					batchSums[u] = sha256.Sum256(buf[s : s+int(dedupUnit)])
				}
			}(lo, hi)
		}
		hwg.Wait()
	}

	assignDataBlocks := func(id erofs.NodeID, lIdx int, ent AgentFSLayerEntry) error {
		dataOff := ent.DataOffset
		blocks := ent.DataBlocks
		if blocks == 0 {
			return nil
		}
		// Stage 1: Whole-file O(1) contiguous dedup using precomputed FileSHA256:
		// - FileLevelDedup: applies to all regular files.
		// - TieredDedup: applies to small files (blocks <= dedupUnitBlocks).
		// - HybridDedup: checks whole-file hit FIRST for ALL files (both small & large!);
		//   on hit, reuses contiguous blocks with 0 reads & 0 SHA-256. On miss for small
		//   files, registers & emits contiguously; on miss for large files, falls through
		//   to Stage 2 (ZeroBlockOnly or parallel stride dedup).
		if opts.HybridDedup && ent.FileSHA256 != "" {
			fk := fileDedupKey{blocks: blocks, hash: ent.FileSHA256}
			if existingStart, ok := fileDedupMap[fk]; ok {
				if err := addContiguousBlocks(id, existingStart, blocks); err != nil {
					return err
				}
				stats.DedupBlocksSaved += blocks
				return nil
			}
			// Small file (<= stride, or <= 4 blocks when ZeroBlockOnly): register and emit contiguously.
			smallLimit := dedupUnitBlocks
			if smallLimit == 0 {
				smallLimit = 4 // 16 KiB
			}
			if blocks <= smallLimit {
				startBlk := nextBlock
				fileDedupMap[fk] = startBlk
				if err := addContiguousBlocks(id, startBlk, blocks); err != nil {
					return err
				}
				copies = append(copies, blockExtentCopy{
					layerIdx: lIdx,
					srcOff:   int64(dataOff),
					dstBlock: startBlk,
					length:   int64(blocks * agentFSBlockSize),
				})
				nextBlock += blocks
				return nil
			}
			// Large file missed whole-file dedup: fall through to Stage 2.
			if opts.ZeroBlockOnly {
				lf := layerFiles[lIdx]
				startBefore := nextBlock
				savedBefore := stats.DedupBlocksSaved
				maxBatchBlocks := uint64(len(blockBuf)) / agentFSBlockSize
				for b := uint64(0); b < blocks; {
					batchBlk := min(maxBatchBlocks, blocks-b)
					batchLen := int(batchBlk * agentFSBlockSize)
					batchOff := int64(dataOff + b*agentFSBlockSize)
					if _, err := lf.ReadAt(blockBuf[:batchLen], batchOff); err != nil {
						return err
					}
					for k := uint64(0); k < batchBlk; k++ {
						pg := blockBuf[k*agentFSBlockSize : (k+1)*agentFSBlockSize]
						if isAllZero4K(pg) {
							if hasZeroBlock {
								if err := addContiguousBlocks(id, zeroBlockIdx, 1); err != nil {
									return err
								}
								stats.DedupBlocksSaved++
								continue
							}
							zeroBlockIdx = nextBlock
							hasZeroBlock = true
						}
						blk := nextBlock
						nextBlock++
						if err := addContiguousBlocks(id, blk, 1); err != nil {
							return err
						}
						copies = append(copies, blockExtentCopy{
							layerIdx: lIdx,
							srcOff:   batchOff + int64(k*agentFSBlockSize),
							dstBlock: blk,
							length:   agentFSBlockSize,
						})
					}
					b += batchBlk
				}
				// If emitted contiguously (no internal zero dedup), register for future O(1) whole-file hits.
				if stats.DedupBlocksSaved == savedBefore && nextBlock-startBefore == blocks {
					fileDedupMap[fk] = startBefore
				}
				return nil
			}
		}

		useWholeFile := opts.FileLevelDedup || (opts.TieredDedup && dedupUnitBlocks > 0 && blocks <= dedupUnitBlocks)
		if useWholeFile && ent.FileSHA256 != "" {
			fk := fileDedupKey{blocks: blocks, hash: ent.FileSHA256}
			if existingStart, ok := fileDedupMap[fk]; ok {
				if err := addContiguousBlocks(id, existingStart, blocks); err != nil {
					return err
				}
				stats.DedupBlocksSaved += blocks
				return nil
			}
			startBlk := nextBlock
			fileDedupMap[fk] = startBlk
			if err := addContiguousBlocks(id, startBlk, blocks); err != nil {
				return err
			}
			copies = append(copies, blockExtentCopy{
				layerIdx: lIdx,
				srcOff:   int64(dataOff),
				dstBlock: startBlk,
				length:   int64(blocks * agentFSBlockSize),
			})
			nextBlock += blocks
			return nil
		}

		if dedupUnit == 0 {
			startBlk := nextBlock
			if err := addContiguousBlocks(id, startBlk, blocks); err != nil {
				return err
			}
			copies = append(copies, blockExtentCopy{
				layerIdx: lIdx,
				srcOff:   int64(dataOff),
				dstBlock: startBlk,
				length:   int64(blocks * agentFSBlockSize),
			})
			nextBlock += blocks
			return nil
		}

		// Batched 1 MiB read + parallel SHA-256 fixed-unit dedup (4K / 16K / 64K / 128K).
		lf := layerFiles[lIdx]
		startBefore := nextBlock
		savedBefore := stats.DedupBlocksSaved
		maxBatchBlocks := uint64(len(blockBuf)) / agentFSBlockSize
		for b := uint64(0); b < blocks; {
			batchBlk := min(maxBatchBlocks, blocks-b)
			batchLen := int(batchBlk * agentFSBlockSize)
			batchOff := int64(dataOff + b*agentFSBlockSize)
			if _, err := lf.ReadAt(blockBuf[:batchLen], batchOff); err != nil {
				return err
			}
			fullUnits := int(batchBlk / dedupUnitBlocks)
			if fullUnits > 0 {
				hashUnitsParallel(blockBuf[:fullUnits*int(dedupUnit)], fullUnits)
			}
			for u := 0; u < fullUnits; u++ {
				sum := batchSums[u]
				unitOff := batchOff + int64(u)*int64(dedupUnit)
				if existingBlk, ok := dedupMap[sum]; ok {
					if err := addContiguousBlocks(id, existingBlk, dedupUnitBlocks); err != nil {
						return err
					}
					stats.DedupBlocksSaved += dedupUnitBlocks
				} else {
					blk := nextBlock
					nextBlock += dedupUnitBlocks
					dedupMap[sum] = blk
					if err := addContiguousBlocks(id, blk, dedupUnitBlocks); err != nil {
						return err
					}
					copies = append(copies, blockExtentCopy{
						layerIdx: lIdx,
						srcOff:   unitOff,
						dstBlock: blk,
						length:   int64(dedupUnit),
					})
				}
			}
			// Partial tail smaller than dedupUnit: emit contiguously.
			tailBlk := batchBlk % dedupUnitBlocks
			if tailBlk > 0 {
				tailOff := batchOff + int64(fullUnits)*int64(dedupUnit)
				blk := nextBlock
				nextBlock += tailBlk
				if err := addContiguousBlocks(id, blk, tailBlk); err != nil {
					return err
				}
				copies = append(copies, blockExtentCopy{
					layerIdx: lIdx,
					srcOff:   tailOff,
					dstBlock: blk,
					length:   int64(tailBlk * agentFSBlockSize),
				})
			}
			b += batchBlk
		}
		if opts.HybridDedup && ent.FileSHA256 != "" && stats.DedupBlocksSaved == savedBefore && nextBlock-startBefore == blocks {
			fileDedupMap[fileDedupKey{blocks: blocks, hash: ent.FileSHA256}] = startBefore
		}
		return nil
	}

	var walk func(parentID erofs.NodeID, dir *memNode, prefix string) error
	walk = func(parentID erofs.NodeID, dir *memNode, prefix string) error {
		if len(dir.children) == 0 {
			return nil
		}
		names := make([]string, 0, len(dir.children))
		for k := range dir.children {
			names = append(names, k)
		}
		sort.Strings(names) // strictly increasing bytewise order required by go-erofs

		for _, name := range names {
			child := dir.children[name]
			fullPath := name
			if prefix != "" {
				fullPath = prefix + "/" + name
			}
			stats.MergedEntries++

			if child.entry.Type == tar.TypeDir {
				en := tarEntryToEROFSNode(child.entry)
				id, err := builder.Add(parentID, name, en)
				if err != nil {
					return fmt.Errorf("agentfs stream: add dir %s: %w", fullPath, err)
				}
				if err := walk(id, child, fullPath); err != nil {
					return err
				}
				continue
			}

			if child.inode == nil {
				continue
			}
			if child.inode.erofsIDAssigned {
				if _, err := builder.Link(parentID, name, child.inode.erofsID); err != nil {
					return fmt.Errorf("agentfs stream: link %s: %w", fullPath, err)
				}
				continue
			}

			en := tarEntryToEROFSNode(child.inode.entry)
			id, err := builder.Add(parentID, name, en)
			if err != nil {
				return fmt.Errorf("agentfs stream: add %s: %w", fullPath, err)
			}
			child.inode.erofsID = id
			child.inode.erofsIDAssigned = true

			if child.inode.entry.Type == tar.TypeReg || child.inode.entry.Type == tar.TypeRegA {
				stats.MergedRegular++
				if err := assignDataBlocks(id, child.inode.layerIdx, child.inode.entry); err != nil {
					return err
				}
			}
		}
		return nil
	}

	if err := walk(0, root, ""); err != nil {
		return nil, err
	}

	layout, err := builder.Prepare(ctx, nextBlock)
	if err != nil {
		return nil, fmt.Errorf("agentfs stream: prepare layout: %w", err)
	}
	defer layout.Close()

	if err := os.MkdirAll(filepath.Dir(outPath), 0755); err != nil {
		return nil, err
	}
	tmpOut := fmt.Sprintf("%s.tmp-%d-%d", outPath, os.Getpid(), agentFSTmpSeq.Add(1))
	outFile, err := os.OpenFile(tmpOut, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0644)
	if err != nil {
		return nil, err
	}
	defer func() {
		_ = outFile.Close()
		_ = os.Remove(tmpOut)
	}()

	if err := outFile.Truncate(int64(layout.Size())); err != nil {
		return nil, err
	}

	// Write EROFS metadata area.
	if err := layout.WriteMetadata(ctx, outFile); err != nil {
		return nil, fmt.Errorf("agentfs stream: write metadata: %w", err)
	}

	// Coalesce adjacent copies from the same layer file for fewer syscalls.
	dataOff := int64(layout.DataOffset())
	ioBuf := make([]byte, 1<<20)
	for i := 0; i < len(copies); {
		c := copies[i]
		j := i + 1
		for j < len(copies) {
			nx := copies[j]
			if nx.layerIdx == c.layerIdx &&
				nx.srcOff == c.srcOff+c.length &&
				int64(nx.dstBlock*agentFSBlockSize) == int64(c.dstBlock*agentFSBlockSize)+c.length {
				c.length += nx.length
				j++
			} else {
				break
			}
		}
		if err := copyExtent(layerFiles[c.layerIdx], c.srcOff, outFile, dataOff+int64(c.dstBlock*agentFSBlockSize), c.length, ioBuf); err != nil {
			return nil, fmt.Errorf("agentfs stream: copy data extent: %w", err)
		}
		i = j
	}

	if err := outFile.Close(); err != nil {
		return nil, err
	}
	if err := os.Rename(tmpOut, outPath); err != nil {
		return nil, err
	}

	stats.DataBlocks = nextBlock
	stats.EROFSBytes = layout.Size()
	stats.EmitDuration = time.Since(tEmit)
	stats.TotalDuration = time.Since(tStart)
	return stats, nil
}

func copyExtent(src *os.File, srcOff int64, dst *os.File, dstOff int64, n int64, buf []byte) error {
	rem := n
	sOff := srcOff
	dOff := dstOff
	for rem > 0 {
		chunk := int(min(rem, int64(1<<30)))
		copied, err := unix.CopyFileRange(int(src.Fd()), &sOff, int(dst.Fd()), &dOff, chunk, 0)
		if err == nil && copied > 0 {
			rem -= int64(copied)
			continue
		}
		// Fallback to pread/pwrite if copy_file_range is unsupported across filesystems.
		for rem > 0 {
			toRead := int(min(rem, int64(len(buf))))
			nr, rerr := src.ReadAt(buf[:toRead], sOff)
			if nr > 0 {
				if _, werr := dst.WriteAt(buf[:nr], dOff); werr != nil {
					return werr
				}
				sOff += int64(nr)
				dOff += int64(nr)
				rem -= int64(nr)
			}
			if rerr != nil {
				return rerr
			}
		}
		return nil
	}
	return nil
}

// LoadOCILayoutLayers parses a standard OCI Image Layout directory (index.json + blobs/sha256/*)
// and returns the ordered base-to-top AgentFSLayerSpec slice.
func LoadOCILayoutLayers(ociDir string) ([]AgentFSLayerSpec, error) {
	type desc struct {
		MediaType string `json:"mediaType"`
		Digest    string `json:"digest"`
		Size      int64  `json:"size"`
	}
	type indexDoc struct {
		Manifests []desc `json:"manifests"`
	}
	type manifestDoc struct {
		Layers []desc `json:"layers"`
	}

	idxBytes, err := os.ReadFile(filepath.Join(ociDir, "index.json"))
	if err != nil {
		return nil, fmt.Errorf("oci layout: read index.json: %w", err)
	}
	var idx indexDoc
	if err := json.Unmarshal(idxBytes, &idx); err != nil {
		return nil, fmt.Errorf("oci layout: parse index.json: %w", err)
	}
	if len(idx.Manifests) == 0 {
		return nil, errors.New("oci layout: no manifests in index.json")
	}

	blobPath := func(digest string) (string, error) {
		algo, hexStr, ok := strings.Cut(digest, ":")
		if !ok || algo == "" || hexStr == "" {
			return "", fmt.Errorf("oci layout: invalid digest %q", digest)
		}
		return filepath.Join(ociDir, "blobs", algo, hexStr), nil
	}

	// Follow manifest list / image index if nested.
	curDigest := idx.Manifests[0].Digest
	var mf manifestDoc
	for depth := 0; depth < 3; depth++ {
		p, err := blobPath(curDigest)
		if err != nil {
			return nil, err
		}
		b, err := os.ReadFile(p)
		if err != nil {
			return nil, fmt.Errorf("oci layout: read manifest %s: %w", curDigest, err)
		}
		var subIdx indexDoc
		if err := json.Unmarshal(b, &subIdx); err == nil && len(subIdx.Manifests) > 0 {
			curDigest = subIdx.Manifests[0].Digest
			continue
		}
		if err := json.Unmarshal(b, &mf); err != nil {
			return nil, fmt.Errorf("oci layout: parse manifest %s: %w", curDigest, err)
		}
		break
	}

	out := make([]AgentFSLayerSpec, 0, len(mf.Layers))
	for _, l := range mf.Layers {
		p, err := blobPath(l.Digest)
		if err != nil {
			return nil, err
		}
		out = append(out, AgentFSLayerSpec{
			Digest:     l.Digest,
			BlobPath:   p,
			Compressed: strings.Contains(l.MediaType, "gzip"),
		})
	}
	return out, nil
}
