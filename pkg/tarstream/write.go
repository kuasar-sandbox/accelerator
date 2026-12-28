package tarstream

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"io"
	"path"
	"runtime"
	"sort"
	"strconv"
	"strings"

	"github.com/kuasar-sandbox/accelerator/internal/tarstreamio"
	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
)

// WriteTo packages src as a complete Kuasar tarstream artifact on w. The
// sparse map comes from src.RunAt. Every new artifact includes a full presence
// bitmap and a GNU sparse map of actual payload; whole Zero pages need no stored
// bytes. The payload is at most 1 TiB; empty and partial final pages retain their
// exact logical length. Hole boundaries must be page-aligned except at payload
// end. Invalid inputs fail before output rather than changing their logical
// size or holes. Partial Zero pages are synthesized
// without calling ReadAt. Logical Zero always masks lower content. The metadata
// sweep precedes any data read (sparse law 1), so one-pass sources
// work. The plaintext envelope metadata is fixed and deterministic (mode 0644,
// uid/gid 0, epoch mtime): the entry is a transport vessel, not a
// filesystem snapshot. After the payload it appends one
// .kuasar.digest.<hex> entry. The returned carrier digest commits to the
// payload name, logical size, authoritative sparse map, payload bytes, and the
// dense E/S metadata tail declared by IdentityProvider. It is computed while the
// payload is written.
// With a codec the complete canonical stream, including marker and trailer,
// is placed inside encrypted v1 records.
func WriteTo(ctx context.Context, w io.Writer, name string, src sparse.Source, options ...WriteOption) (scheme string, digest string, err error) {
	opts, err := parseWriteOptions(options)
	if err != nil {
		return "", "", err
	}
	plan, err := makeWritePlanLimited(ctx, name, src, opts.indexMemory)
	if err != nil {
		return "", "", err
	}

	if dst, ok := w.(tarstreamio.PipelinedWriter); ok {
		w = dst.Writer
		opts.pipeline = plan.packedSize >= tarstreamio.MinPipelineBytes && runtime.GOMAXPROCS(0) > 1
	}
	output, err := plan.output(opts)
	if err != nil {
		return "", "", err
	}
	plainDigest, err := output.write(ctx, w, src, nil)
	if err != nil {
		return "", "", err
	}
	scheme, external := externalDigest(opts.codec, plainDigest)
	return scheme, hex.EncodeToString(external[:]), nil
}

type outputPlan struct {
	plan   *writePlan
	opts   writeOptions
	header envelopeHeader
	size   int64
}

func (p *writePlan) output(opts writeOptions) (outputPlan, error) {
	out := outputPlan{plan: p, opts: opts, size: p.plaintextSize}
	if opts.codec != nil {
		header, err := makeEnvelopeHeader(p)
		if err != nil {
			return outputPlan{}, err
		}
		out.header = header
		out.size, err = header.physicalSize()
		if err != nil {
			return outputPlan{}, err
		}
	}
	return out, nil
}

func (o *outputPlan) write(ctx context.Context, w io.Writer, src sparse.Source, declared *carrierIdentity) ([32]byte, error) {
	if o.opts.codec == nil {
		return emitPlan(ctx, w, o.plan, src, o.opts, declared)
	}
	prefix, plainHeader, recordCodec, err := writeEncryptedHeader(w, o.opts.codec, o.header)
	if err != nil {
		return [32]byte{}, err
	}
	records := newRecordWriter(w, recordCodec, prefix, plainHeader, o.header)
	digest, err := emitPlan(ctx, records, o.plan, src, o.opts, declared)
	if err != nil {
		return [32]byte{}, err
	}
	return digest, records.Close()
}

type writePlan struct {
	name          string
	logical       int64
	stored        int64
	sparseMap     []byte
	extents       []extent
	prefixParts   [5][]byte
	packedStart   int64
	packedSize    int64
	payloadPad    int
	plaintextSize int64
	payloadSize   int64
	payloadPacked int64
	presence      []byte
}

func (p *writePlan) writePrefix(w io.Writer) error {
	for _, part := range p.prefixParts {
		if err := writeFull(w, part); err != nil {
			return err
		}
	}
	return nil
}

func makeWritePlan(name string, src sparse.Source) (*writePlan, error) {
	return makeWritePlanLimited(context.Background(), name, src, 0)
}

func makeWritePlanLimited(ctx context.Context, name string, src sparse.Source, memoryLimit uint64) (*writePlan, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	name = normalizeName(name)
	if name == "" {
		return nil, fmt.Errorf("tarstream: empty entry name")
	}
	if strings.HasPrefix(name, DigestMarkerPrefix) || name == presenceName {
		return nil, fmt.Errorf("tarstream: entry name %q uses reserved digest marker prefix", name)
	}
	if src.Size() > 1<<62 {
		return nil, fmt.Errorf("tarstream: %s: size %d overflows", name, src.Size())
	}
	size := int64(src.Size())
	// Conservative charge covers slice growth/copies, decimal map construction
	// and its copied payload prefix, plus payload and layout-hash buffers.
	indexMemory := uint64(2 << 20)
	charge := func(n uint64) error {
		if memoryLimit != 0 && (indexMemory > memoryLimit || n > memoryLimit-indexMemory) {
			return fmt.Errorf("tarstream: writer index memory limit exceeded")
		}
		indexMemory += n
		return nil
	}
	if err := charge(uint64(len(name)) * 8); err != nil {
		return nil, err
	}

	payloadSize := size
	if provider, ok := src.(IdentityProvider); ok {
		declared, _, _ := provider.PayloadCommitment()
		if declared > uint64(size) {
			return nil, fmt.Errorf("tarstream: payload exceeds logical size")
		}
		payloadSize = int64(declared)
	}
	presence, err := planPresence(ctx, src, uint64(payloadSize), charge)
	if err != nil {
		return nil, err
	}
	// Only actual payload is indexed in the new encoding. The presence bitmap
	// carries logical Zero; the business metadata tail remains dense.
	var extents []extent
	appendExtent := func(start, end uint64) error {
		if end <= start {
			return nil
		}
		if n := len(extents); n > 0 && extents[n-1].Offset+extents[n-1].Size == int64(start) {
			extents[n-1].Size += int64(end - start)
			return nil
		}
		if len(extents)+2 > maxSparseExtents {
			return fmt.Errorf("tarstream: sparse extent limit exceeded (including sentinel)")
		}
		if err := charge(512); err != nil {
			return err
		}
		extents = append(extents, extent{Offset: int64(start), Size: int64(end - start)})
		return nil
	}
	for off := uint64(0); off < uint64(size); {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		run, err := src.RunAt(off, uint64(size)-off)
		if err != nil {
			return nil, err
		}
		kind, end := run.Kind(), run.End()
		if end <= off || end > uint64(size) {
			return nil, fmt.Errorf("tarstream: invalid source run")
		}
		if off < uint64(payloadSize) {
			presenceEnd := min(end, uint64(payloadSize))
			if kind == sparse.Hole {
				if off%presencePage != 0 || (presenceEnd != uint64(payloadSize) && presenceEnd%presencePage != 0) {
					return nil, fmt.Errorf("tarstream: source presence changed during planning")
				}
			} else if kind == sparse.Data || kind == sparse.Zero {
				setPresenceRange(presence, off/presencePage, presencePages(presenceEnd))
			}
		}
		switch kind {
		case sparse.Hole:
			// Absent pages are recorded by the presence bitmap.
		case sparse.Data:
			if err := appendExtent(off, end); err != nil {
				return nil, err
			}
		case sparse.Zero:
			// Omit only complete Zero pages before the independent dense tail.
			zeroStart := (off + presencePage - 1) / presencePage * presencePage
			zeroEnd := min(end, uint64(payloadSize)) / presencePage * presencePage
			if zeroStart < zeroEnd {
				if err := appendExtent(off, zeroStart); err != nil {
					return nil, err
				}
				if err := appendExtent(zeroEnd, end); err != nil {
					return nil, err
				}
			} else if err := appendExtent(off, end); err != nil {
				return nil, err
			}
		default:
			return nil, fmt.Errorf("tarstream: invalid source kind")
		}
		off = end
	}
	var dataSize int64
	for _, e := range extents {
		if e.Size > 0 && dataSize > 1<<62-e.Size {
			return nil, fmt.Errorf("tarstream: %s: packed data size overflows", name)
		}
		dataSize += e.Size
	}

	payloadPacked, tailDense := payloadExtentStats(extents, payloadSize, size)
	if !tailDense {
		return nil, fmt.Errorf("tarstream: %s: metadata tail [%d,%d) contains a hole", name, payloadSize, size)
	}
	if size-payloadSize > maxMetadataTailSize {
		return nil, fmt.Errorf("tarstream: %s: metadata tail size %d exceeds %d", name, size-payloadSize, maxMetadataTailSize)
	}
	if err := charge(uint64(size - payloadSize)); err != nil {
		return nil, err
	}

	// Every new artifact uses GNU sparse 1.0 alongside the presence bitmap.
	// Include GNU's trailing (size, 0) sentinel even for dense or all-Hole data.
	var mapBuf bytes.Buffer
	mapBuf.WriteString(strconv.Itoa(len(extents) + 1))
	mapBuf.WriteByte('\n')
	for _, e := range extents {
		mapBuf.WriteString(strconv.FormatInt(e.Offset, 10))
		mapBuf.WriteByte('\n')
		mapBuf.WriteString(strconv.FormatInt(e.Size, 10))
		mapBuf.WriteByte('\n')
	}
	mapBuf.WriteString(strconv.FormatInt(size, 10))
	mapBuf.WriteString("\n0\n")
	if pad := (512 - mapBuf.Len()%512) % 512; pad > 0 {
		mapBuf.Write(zeroBlock[:pad])
	}
	sparseMap := mapBuf.Bytes()
	if dataSize > 1<<62-int64(len(sparseMap)) {
		return nil, fmt.Errorf("tarstream: %s: stored size overflows", name)
	}
	stored := int64(len(sparseMap)) + dataSize

	prefix := payloadPrefix(name, size, stored, sparseMap, payloadSize, true)
	presenceHeader := makePresenceHeader(presence, uint64(payloadSize))
	bodySize := presenceHeaderSize + len(presence)
	h := ustarBlock(rawHeader{name: presenceName, mode: 0o444, size: int64(bodySize), typeflag: '0'})
	presencePad := (512 - bodySize%512) % 512
	prefixParts := [5][]byte{h[:], presenceHeader[:], presence, zeroBlock[:presencePad], prefix}
	var packedStart int64
	for _, part := range prefixParts {
		packedStart += int64(len(part))
	}
	payloadPad := int((512 - stored%512) % 512)
	plaintextSize := packedStart + dataSize + int64(payloadPad) + canonicalSuffixSize
	if plaintextSize < 0 || plaintextSize > 1<<62 {
		return nil, fmt.Errorf("tarstream: %s: artifact size overflows", name)
	}
	return &writePlan{
		name:          name,
		logical:       size,
		stored:        stored,
		sparseMap:     sparseMap,
		extents:       extents,
		prefixParts:   prefixParts,
		packedStart:   packedStart,
		packedSize:    dataSize,
		payloadPad:    payloadPad,
		plaintextSize: plaintextSize,
		payloadSize:   payloadSize,
		payloadPacked: payloadPacked,
		presence:      presence,
	}, nil
}

// payloadPrefix renders all canonical bytes before the packed payload. The
// sparse map, when present, is part of this prefix.
func payloadPrefix(name string, logical, stored int64, sparseMap []byte, payloadSize int64, presence bool) []byte {
	headers := makePayloadHeaders(name, logical, stored, payloadSize, sparseMap != nil, presence)
	var prefix bytes.Buffer
	prefix.Write(headers.paxHeader[:])
	prefix.Write(headers.pax)
	if pad := (512 - len(headers.pax)%512) % 512; pad > 0 {
		prefix.Write(zeroBlock[:pad])
	}
	prefix.Write(headers.payloadHeader[:])
	if sparseMap != nil {
		prefix.Write(sparseMap)
	}
	return prefix.Bytes()
}

type payloadHeaders struct {
	records       map[string]string
	pax           []byte
	paxHeader     [512]byte
	payloadHeader [512]byte
}

// makePayloadHeaders is the single canonical transport-header definition used
// by both the encoder and the identity validator.
func makePayloadHeaders(name string, logical, stored, payloadSize int64, sparseEncoding, presence bool) payloadHeaders {
	ustarName := name
	records := map[string]string{
		"path":         name,
		"size":         strconv.FormatInt(stored, 10),
		payloadSizePAX: strconv.FormatInt(payloadSize, 10),
	}
	if presence {
		records[presencePAX] = "1"
	}
	if sparseEncoding {
		// GNU mangles the ustar name of sparse entries; readers recover the
		// real name from GNU.sparse.name. "0" replaces GNU's pid.
		ustarName = path.Join(path.Dir(name), "GNUSparseFile.0", path.Base(name))
		records["path"] = ustarName
		records["GNU.sparse.major"] = "1"
		records["GNU.sparse.minor"] = "0"
		records["GNU.sparse.name"] = name
		records["GNU.sparse.realsize"] = strconv.FormatInt(logical, 10)
	}
	pax := encodePAX(records)
	return payloadHeaders{
		records: records,
		pax:     pax,
		paxHeader: ustarBlock(rawHeader{
			name: "PaxHeaders.0/" + truncateStr(path.Base(name), 80), mode: 0o644,
			size: int64(len(pax)), typeflag: 'x',
		}),
		payloadHeader: ustarBlock(rawHeader{
			name: truncateStr(ustarName, 100), mode: 0o644, size: stored, typeflag: '0',
		}),
	}
}

func (p *writePlan) accumulator(ctx context.Context) *identityAccumulator {
	return newIdentityAccumulator(
		ctx, uint64(p.payloadSize), nil, p.payloadPacked, p.logical-p.payloadSize, p.presence, p.extents,
	)
}

func (p *writePlan) copyPayload(ctx context.Context, w io.Writer, src sparse.Source, async *identityAccumulator) (err error) {
	if len(p.extents) == 0 {
		return nil
	}
	out := payloadCopy{dst: w, buf: make([]byte, copyBufSize)}
	if async != nil {
		out.spare = make([]byte, copyBufSize)
		out.jobs = make(chan []byte)
		out.done = make(chan struct{})
		go out.hash(async)
		defer func() {
			close(out.jobs)
			<-out.done
			if err == nil {
				err = out.err
			}
		}()
	}
	for _, e := range p.extents {
		if err := copyExtent(ctx, &out, src, e, p.name); err != nil {
			return err
		}
	}
	return nil
}

// emitPlan writes one canonical plaintext stream. Only a pinned PreparedWrite
// may supply a declaration. The ordinary writer always measures the bytes.
func emitPlan(ctx context.Context, w io.Writer, plan *writePlan, src sparse.Source, opts writeOptions, declared *carrierIdentity) ([32]byte, error) {
	if err := plan.writePrefix(w); err != nil {
		return [32]byte{}, err
	}
	payloadWriter := w
	var identity, async *identityAccumulator
	if declared == nil {
		identity = plan.accumulator(ctx)
		if opts.pipeline {
			// Keep the synchronous path's rejection of a short payload write.
			payloadWriter = io.MultiWriter(w)
			async = identity
		} else {
			payloadWriter = io.MultiWriter(w, identity)
		}
	}
	if err := plan.copyPayload(ctx, payloadWriter, src, async); err != nil {
		return [32]byte{}, err
	}
	if err := ctx.Err(); err != nil {
		return [32]byte{}, err
	}
	if opts.beforeCommit != nil {
		if err := opts.beforeCommit(ctx); err != nil {
			return [32]byte{}, fmt.Errorf("tarstream: %s: before commit: %w", plan.name, err)
		}
	}
	if plan.payloadPad > 0 {
		if err := writeFull(w, zeroBlock[:plan.payloadPad]); err != nil {
			return [32]byte{}, err
		}
	}
	var computed carrierIdentity
	if declared != nil {
		computed = *declared
	} else {
		var err error
		computed, err = identity.finish(plan.name, uint64(plan.logical), uint64(plan.payloadSize))
		if err != nil {
			return [32]byte{}, err
		}
		if opts.identityCheck != nil {
			if err := opts.identityCheck(computed.digest); err != nil {
				return [32]byte{}, fmt.Errorf("tarstream: %s: logical identity: %w", plan.name, err)
			}
		}
	}
	hexDigest := hex.EncodeToString(computed.digest[:])
	marker := ustarBlock(rawHeader{
		name:     DigestMarkerPrefix + hexDigest,
		mode:     0o444,
		size:     40,
		typeflag: '0',
	})
	if err := writeFull(w, marker[:]); err != nil {
		return [32]byte{}, err
	}
	var markerBody [512]byte
	binary.BigEndian.PutUint64(markerBody[:8], computed.payloadSize)
	copy(markerBody[8:40], computed.payload[:])
	if err := writeFull(w, markerBody[:]); err != nil {
		return [32]byte{}, err
	}
	// End of archive: two zero blocks.
	if err := writeFull(w, zeroBlock2[:]); err != nil {
		return [32]byte{}, err
	}
	return computed.digest, nil
}

const copyBufSize = 256 << 10

var (
	zeroBlock  [512]byte
	zeroBlock2 [1024]byte
)

// The unbuffered handoff gives the worker exclusive access to the filled
// buffer. It can accept the next chunk only after releasing the previous one.
type payloadCopy struct {
	dst        io.Writer
	buf, spare []byte
	jobs       chan []byte
	done       chan struct{}
	err        error // read only after done closes
}

func (c *payloadCopy) hash(identity *identityAccumulator) {
	defer close(c.done)
	for data := range c.jobs {
		if c.err = writeFull(identity, data); c.err != nil {
			return
		}
	}
}

func (c *payloadCopy) emit(chunk []byte) error {
	if err := writeFull(c.dst, chunk); err != nil {
		return err
	}
	if c.jobs != nil {
		select {
		case c.jobs <- chunk:
			c.buf, c.spare = c.spare, c.buf
		case <-c.done:
			return c.err
		}
	}
	return nil
}

// copyExtent writes the logical bytes of one data extent: Data runs
// are read from src, Zero runs are synthesized without a read. A
// short or failing source is a hard error — the header size is
// already committed, so the stream must fail loudly rather than be
// silently corrupt.
func copyExtent(ctx context.Context, out *payloadCopy, src sparse.Source, e extent, name string) error {
	off, end := uint64(e.Offset), uint64(e.Offset+e.Size)
	for off < end {
		run, err := src.RunAt(off, end-off)
		if err != nil {
			return fmt.Errorf("%s: classify @ %d: %w", name, off, err)
		}
		kind, runEnd := run.Kind(), run.End()
		if runEnd <= off || runEnd > end {
			return fmt.Errorf("%s: invalid run [%d,%d) inside data extent ending at %d", name, off, runEnd, end)
		}
		if kind != sparse.Zero && kind != sparse.Data && kind != sparse.Hole {
			return fmt.Errorf("%s: invalid run kind %d @ %d", name, kind, off)
		}
		if kind == sparse.Hole {
			return fmt.Errorf("%s: hole @ %d inside a data extent (inconsistent RunAt)", name, off)
		}
		for off < runEnd {
			if err := ctx.Err(); err != nil {
				return err
			}
			n := len(out.buf)
			if rest := runEnd - off; rest < uint64(n) {
				n = int(rest)
			}
			chunk := out.buf[:n]
			if kind == sparse.Zero {
				clear(chunk)
			} else if m, err := run.ReadAt(ctx, chunk, off-run.Offset()); err != nil {
				return fmt.Errorf("%s: read @ %d: %w", name, off, err)
			} else if m != n {
				return fmt.Errorf("%s: source returned invalid length %d for %d bytes @ %d", name, m, n, off)
			}
			if err := out.emit(chunk); err != nil {
				return err
			}
			off += uint64(n)
		}
	}
	return nil
}

// encodePAX renders PAX records ("len key=value\n", sorted by key for
// deterministic output).
func encodePAX(recs map[string]string) []byte {
	keys := make([]string, 0, len(recs))
	for k := range recs {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var buf bytes.Buffer
	for _, k := range keys {
		v := recs[k]
		size := len(k) + len(v) + 3 // " " + "=" + "\n"
		size += len(strconv.Itoa(size))
		record := strconv.Itoa(size) + " " + k + "=" + v + "\n"
		if len(record) != size { // digit-count changed; re-render once
			size = len(record)
			record = strconv.Itoa(size) + " " + k + "=" + v + "\n"
		}
		buf.WriteString(record)
	}
	return buf.Bytes()
}

func truncateStr(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n]
}

// rawHeader carries the few ustar fields the raw encoder needs; PAX
// records override everything that matters on the reader side.
type rawHeader struct {
	name     string
	mode     int64
	size     int64
	typeflag byte
}

// ustarBlock encodes a 512-byte ustar header with a valid checksum.
// uid/gid/mtime are fixed to zero (deterministic transport envelope).
func ustarBlock(h rawHeader) [512]byte {
	var b [512]byte
	copy(b[0:100], h.name)
	octal(b[100:108], h.mode)
	octal(b[108:116], 0) // uid
	octal(b[116:124], 0) // gid
	octal(b[124:136], h.size)
	octal(b[136:148], 0) // mtime: epoch
	copy(b[148:156], "        ")
	b[156] = h.typeflag
	copy(b[257:263], "ustar\x00")
	copy(b[263:265], "00")
	var sum int64
	for _, c := range b {
		sum += int64(c)
	}
	s := strconv.FormatInt(sum, 8)
	for len(s) < 6 {
		s = "0" + s
	}
	copy(b[148:154], s)
	b[154] = 0
	b[155] = ' '
	return b
}

// octal writes a NUL-terminated octal field; out-of-range values
// become zero (the PAX record carries the real one).
func octal(dst []byte, v int64) {
	width := len(dst) - 1
	if v < 0 {
		v = 0
	}
	s := strconv.FormatInt(v, 8)
	if len(s) > width {
		s = "0"
	}
	for len(s) < width {
		s = "0" + s
	}
	copy(dst, s)
	dst[width] = 0
}
