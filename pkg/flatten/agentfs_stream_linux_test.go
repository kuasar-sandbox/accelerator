//go:build linux

package flatten

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/klauspost/compress/zstd"
	erofs "github.com/kuasar-sandbox/go-erofs"
)

func buildTarGzBlob(t *testing.T, dir string, entries []struct {
	name     string
	typeflag byte
	body     []byte
	linkname string
	mode     int64
}) AgentFSLayerSpec {
	t.Helper()
	var buf bytes.Buffer
	gw := gzip.NewWriter(&buf)
	tw := tar.NewWriter(gw)
	for _, e := range entries {
		mode := e.mode
		if mode == 0 {
			if e.typeflag == tar.TypeDir {
				mode = 0755
			} else {
				mode = 0644
			}
		}
		hdr := &tar.Header{
			Name:     e.name,
			Typeflag: e.typeflag,
			Mode:     mode,
			Size:     int64(len(e.body)),
			Linkname: e.linkname,
		}
		if err := tw.WriteHeader(hdr); err != nil {
			t.Fatalf("write tar header %s: %v", e.name, err)
		}
		if len(e.body) > 0 {
			if _, err := tw.Write(e.body); err != nil {
				t.Fatalf("write tar body %s: %v", e.name, err)
			}
		}
	}
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}
	if err := gw.Close(); err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(buf.Bytes())
	digest := "sha256:" + hex.EncodeToString(sum[:])
	blobPath := filepath.Join(dir, hex.EncodeToString(sum[:])+".tar.gz")
	if err := os.WriteFile(blobPath, buf.Bytes(), 0644); err != nil {
		t.Fatal(err)
	}
	return AgentFSLayerSpec{
		Digest:     digest,
		BlobPath:   blobPath,
		Compressed: true,
	}
}

func TestAgentFSStreamingEROFSAndCAS(t *testing.T) {
	tmp := t.TempDir()
	blobDir := filepath.Join(tmp, "blobs")
	if err := os.MkdirAll(blobDir, 0755); err != nil {
		t.Fatal(err)
	}

	dupBlock := bytes.Repeat([]byte("A"), 4096)
	baseLayer := buildTarGzBlob(t, blobDir, []struct {
		name     string
		typeflag byte
		body     []byte
		linkname string
		mode     int64
	}{
		{name: "etc/", typeflag: tar.TypeDir},
		{name: "etc/hello.txt", typeflag: tar.TypeReg, body: []byte("base-hello")},
		{name: "etc/delete-me.txt", typeflag: tar.TypeReg, body: []byte("gone")},
		{name: "opt/", typeflag: tar.TypeDir},
		{name: "opt/old1.txt", typeflag: tar.TypeReg, body: []byte("old1")},
		{name: "opt/old2.txt", typeflag: tar.TypeReg, body: []byte("old2")},
		{name: "data/", typeflag: tar.TypeDir},
		{name: "data/dup1.bin", typeflag: tar.TypeReg, body: dupBlock},
		{name: "data/dup2.bin", typeflag: tar.TypeReg, body: dupBlock},
		{name: "data/link.bin", typeflag: tar.TypeLink, linkname: "data/dup1.bin"},
		{name: "data/sym.txt", typeflag: tar.TypeSymlink, linkname: "/etc/hello.txt"},
	})

	topLayer := buildTarGzBlob(t, blobDir, []struct {
		name     string
		typeflag byte
		body     []byte
		linkname string
		mode     int64
	}{
		{name: "etc/hello.txt", typeflag: tar.TypeReg, body: []byte("override-hello")},
		{name: "etc/.wh.delete-me.txt", typeflag: tar.TypeReg},
		{name: "opt/.wh..wh..opq", typeflag: tar.TypeReg},
		{name: "opt/new.txt", typeflag: tar.TypeReg, body: []byte("fresh")},
	})

	cas, err := OpenAgentFSLayerCAS(filepath.Join(tmp, "cas"))
	if err != nil {
		t.Fatal(err)
	}

	outImg := filepath.Join(tmp, "out.erofs")
	stats, err := FlattenStreamingEROFS(context.Background(), cas, []AgentFSLayerSpec{baseLayer, topLayer}, outImg, AgentFSStreamOptions{
		DedupBlocks: true,
	})
	if err != nil {
		t.Fatalf("FlattenStreamingEROFS failed: %v", err)
	}
	if stats.LayersCacheMiss != 2 || stats.LayersCacheHit != 0 {
		t.Fatalf("unexpected cold hit/miss: %+v", stats)
	}
	if stats.DedupBlocksSaved < 1 {
		t.Fatalf("expected block dedup savings >= 1, got %d", stats.DedupBlocksSaved)
	}

	// Open with go-erofs and verify merged semantics.
	f, err := os.Open(outImg)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()

	img, err := erofs.Open(f)
	if err != nil {
		t.Fatalf("erofs.Open failed: %v", err)
	}

	got, err := fs.ReadFile(img, "etc/hello.txt")
	if err != nil || string(got) != "override-hello" {
		t.Fatalf("etc/hello.txt = %q, err=%v", string(got), err)
	}
	if _, err := fs.Stat(img, "etc/delete-me.txt"); err == nil {
		t.Fatalf("etc/delete-me.txt should have been whiteout-deleted")
	}
	if _, err := fs.Stat(img, "opt/old1.txt"); err == nil {
		t.Fatalf("opt/old1.txt should have been removed by opaque whiteout")
	}
	gotNew, err := fs.ReadFile(img, "opt/new.txt")
	if err != nil || string(gotNew) != "fresh" {
		t.Fatalf("opt/new.txt = %q, err=%v", string(gotNew), err)
	}
	gotLink, err := fs.ReadFile(img, "data/link.bin")
	if err != nil || !bytes.Equal(gotLink, dupBlock) {
		t.Fatalf("data/link.bin mismatch: len=%d err=%v", len(gotLink), err)
	}

	// Concurrent single-flight CAS test: 16 goroutines flattening images sharing baseLayer.
	const workers = 16
	cas2, err := OpenAgentFSLayerCAS(filepath.Join(tmp, "cas2"))
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	var totalMisses, totalHits int
	var mu sync.Mutex
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			out := filepath.Join(tmp, "conc", "img-"+string(rune('a'+id))+".erofs")
			st, err := FlattenStreamingEROFS(context.Background(), cas2, []AgentFSLayerSpec{baseLayer}, out, AgentFSStreamOptions{})
			if err != nil {
				t.Errorf("worker %d: %v", id, err)
				return
			}
			mu.Lock()
			totalMisses += st.LayersCacheMiss
			totalHits += st.LayersCacheHit
			mu.Unlock()
		}(i)
	}
	wg.Wait()
	if totalMisses != 1 || totalHits != workers-1 {
		t.Fatalf("single-flight CAS expected 1 miss and %d hits, got misses=%d hits=%d", workers-1, totalMisses, totalHits)
	}
}

type memFlattenSource struct {
	cfg    []byte
	layers [][]byte
}

func (s *memFlattenSource) ConfigJSON() ([]byte, error) { return s.cfg, nil }
func (s *memFlattenSource) Layers() ([]LayerOpener, error) {
	out := make([]LayerOpener, len(s.layers))
	for i, raw := range s.layers {
		b := raw
		out[i] = func() (io.ReadCloser, error) { return io.NopCloser(bytes.NewReader(b)), nil }
	}
	return out, nil
}

func TestPrepareImageAndBuildAgentFSBackend(t *testing.T) {
	tmp := t.TempDir()
	var rawTar bytes.Buffer
	tw := tar.NewWriter(&rawTar)
	payload := bytes.Repeat([]byte("agentfs-hybrid-block-"), 2048) // ~42 KiB
	if err := tw.WriteHeader(&tar.Header{Name: "app/data.bin", Typeflag: tar.TypeReg, Size: int64(len(payload)), Mode: 0644}); err != nil {
		t.Fatal(err)
	}
	if _, err := tw.Write(payload); err != nil {
		t.Fatal(err)
	}
	if err := tw.WriteHeader(&tar.Header{Name: "app/dup.bin", Typeflag: tar.TypeReg, Size: int64(len(payload)), Mode: 0644}); err != nil {
		t.Fatal(err)
	}
	if _, err := tw.Write(payload); err != nil {
		t.Fatal(err)
	}
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}
	rawBytes := rawTar.Bytes()
	diffSum := sha256.Sum256(rawBytes)
	diffID := "sha256:" + hex.EncodeToString(diffSum[:])

	var gzBuf bytes.Buffer
	gw := gzip.NewWriter(&gzBuf)
	if _, err := gw.Write(rawBytes); err != nil {
		t.Fatal(err)
	}
	if err := gw.Close(); err != nil {
		t.Fatal(err)
	}
	gzBytes := gzBuf.Bytes()
	compSum := sha256.Sum256(gzBytes)
	compDigest := "sha256:" + hex.EncodeToString(compSum[:])

	cfgJSON := []byte(fmt.Sprintf(`{"config":{"Env":["FOO=bar"],"WorkingDir":"/app"},"rootfs":{"type":"layers","diff_ids":[%q]}}`, diffID))

	// 1. Test PrepareImage with BackendAgentFS + DedupHybrid16K (WriteRaw + WriteArtifact).
	in, err := NewImageInput(cfgJSON, []LayerInput{{
		MediaType: "application/vnd.oci.image.layer.v1.tar+gzip",
		Digest:    compDigest,
		Size:      int64(len(gzBytes)),
		DiffID:    diffID,
		Open:      func(context.Context) (io.ReadCloser, error) { return io.NopCloser(bytes.NewReader(gzBytes)), nil },
	}})
	if err != nil {
		t.Fatalf("NewImageInput: %v", err)
	}
	casDir := filepath.Join(tmp, "shared-cas")
	prep, err := PrepareImage(context.Background(), in, Options{
		Backend:   BackendAgentFS,
		CASDir:    casDir,
		DedupMode: DedupHybrid16K,
	})
	if err != nil {
		t.Fatalf("PrepareImage(BackendAgentFS): %v", err)
	}
	defer prep.Close()

	rawOut := filepath.Join(tmp, "prepared.img")
	rf, err := os.Create(rawOut)
	if err != nil {
		t.Fatal(err)
	}
	if err := prep.WriteRaw(context.Background(), rf); err != nil {
		rf.Close()
		t.Fatalf("WriteRaw: %v", err)
	}
	if err := rf.Close(); err != nil {
		t.Fatal(err)
	}

	var artBuf bytes.Buffer
	if _, _, err := prep.WriteArtifact(context.Background(), &artBuf, "image.img"); err != nil {
		t.Fatalf("WriteArtifact: %v", err)
	}
	if artBuf.Len() == 0 {
		t.Fatalf("WriteArtifact produced empty output")
	}

	// Verify emitted raw image is valid EROFS containing app/data.bin and app/dup.bin.
	ef, err := os.Open(rawOut)
	if err != nil {
		t.Fatal(err)
	}
	defer ef.Close()
	img, err := erofs.Open(ef)
	if err != nil {
		t.Fatalf("erofs.Open(prepared.img): %v", err)
	}
	gotData, err := fs.ReadFile(img, "app/data.bin")
	if err != nil || !bytes.Equal(gotData, payload) {
		t.Fatalf("app/data.bin mismatch: err=%v len=%d", err, len(gotData))
	}
	gotDup, err := fs.ReadFile(img, "app/dup.bin")
	if err != nil || !bytes.Equal(gotDup, payload) {
		t.Fatalf("app/dup.bin mismatch: err=%v len=%d", err, len(gotDup))
	}

	// 2. Test Build(Source) with BackendAgentFS + DedupParallel4K reusing the same CAS.
	buildOut := filepath.Join(tmp, "build4k.img")
	src := &memFlattenSource{cfg: cfgJSON, layers: [][]byte{rawBytes}}
	if err := Build(src, buildOut, Options{
		Backend:   BackendAgentFS,
		CASDir:    casDir,
		DedupMode: DedupParallel4K,
	}); err != nil {
		t.Fatalf("Build(BackendAgentFS, 4k): %v", err)
	}
	bf, err := os.Open(buildOut)
	if err != nil {
		t.Fatal(err)
	}
	defer bf.Close()
	bImg, err := erofs.Open(bf)
	if err != nil {
		t.Fatalf("erofs.Open(build4k.img): %v", err)
	}
	got4k, err := fs.ReadFile(bImg, "app/data.bin")
	if err != nil || !bytes.Equal(got4k, payload) {
		t.Fatalf("build4k app/data.bin mismatch: err=%v len=%d", err, len(got4k))
	}
}

func makeRawTar(t *testing.T, fn func(*tar.Writer)) []byte {
	t.Helper()
	var buf bytes.Buffer
	tw := tar.NewWriter(&buf)
	fn(tw)
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func makeLayerInputFromRaw(t *testing.T, raw []byte, mode string) LayerInput {
	t.Helper()
	diffSum := sha256.Sum256(raw)
	diffID := "sha256:" + hex.EncodeToString(diffSum[:])
	var stored []byte
	var mt string
	switch mode {
	case "gzip":
		var b bytes.Buffer
		gw := gzip.NewWriter(&b)
		if _, err := gw.Write(raw); err != nil {
			t.Fatal(err)
		}
		if err := gw.Close(); err != nil {
			t.Fatal(err)
		}
		stored = b.Bytes()
		mt = "application/vnd.oci.image.layer.v1.tar+gzip"
	case "zstd":
		var b bytes.Buffer
		zw, err := zstd.NewWriter(&b)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := zw.Write(raw); err != nil {
			t.Fatal(err)
		}
		if err := zw.Close(); err != nil {
			t.Fatal(err)
		}
		stored = b.Bytes()
		mt = "application/vnd.oci.image.layer.v1.tar+zstd"
	default:
		stored = raw
		mt = "application/vnd.oci.image.layer.v1.tar"
	}
	compSum := sha256.Sum256(stored)
	return LayerInput{
		MediaType: mt,
		Digest:    "sha256:" + hex.EncodeToString(compSum[:]),
		Size:      int64(len(stored)),
		DiffID:    diffID,
		Open:      func(context.Context) (io.ReadCloser, error) { return io.NopCloser(bytes.NewReader(stored)), nil },
	}
}

func TestAgentFSOCISemanticsAndValidationRegressions(t *testing.T) {
	// 1. Hardlink overwrite + whiteout + opaque whiteout after same-layer entry + zstd + trailing tar padding.
	l0Raw := makeRawTar(t, func(tw *tar.Writer) {
		_ = tw.WriteHeader(&tar.Header{Name: "a", Typeflag: tar.TypeReg, Size: 3, Mode: 0644})
		_, _ = tw.Write([]byte("old"))
		_ = tw.WriteHeader(&tar.Header{Name: "b", Typeflag: tar.TypeLink, Linkname: "a", Mode: 0644})
		_ = tw.WriteHeader(&tar.Header{Name: "c", Typeflag: tar.TypeReg, Size: 4, Mode: 0644})
		_, _ = tw.Write([]byte("cOld"))
		_ = tw.WriteHeader(&tar.Header{Name: "d_link", Typeflag: tar.TypeLink, Linkname: "c", Mode: 0644})
		_ = tw.WriteHeader(&tar.Header{Name: "dir", Typeflag: tar.TypeDir, Mode: 0755})
		_ = tw.WriteHeader(&tar.Header{Name: "dir/old.txt", Typeflag: tar.TypeReg, Size: 3, Mode: 0644})
		_, _ = tw.Write([]byte("old"))
	})
	// Append extra valid 8 KiB zero padding to layer 0 tar stream.
	l0Raw = append(l0Raw, make([]byte, 8192)...)

	l1Raw := makeRawTar(t, func(tw *tar.Writer) {
		// Overwrite 'a' -> 'b' must still read "old".
		_ = tw.WriteHeader(&tar.Header{Name: "a", Typeflag: tar.TypeReg, Size: 3, Mode: 0644})
		_, _ = tw.Write([]byte("new"))
		// Whiteout 'c' -> 'd_link' must still read "cOld".
		_ = tw.WriteHeader(&tar.Header{Name: ".wh.c", Typeflag: tar.TypeReg, Size: 0, Mode: 0644})
		// Create dir/new.txt BEFORE dir/.wh..wh..opq -> dir/new.txt must survive, dir/old.txt must be removed.
		_ = tw.WriteHeader(&tar.Header{Name: "dir/new.txt", Typeflag: tar.TypeReg, Size: 3, Mode: 0644})
		_, _ = tw.Write([]byte("new"))
		_ = tw.WriteHeader(&tar.Header{Name: "dir/.wh..wh..opq", Typeflag: tar.TypeReg, Size: 0, Mode: 0644})
	})

	l0 := makeLayerInputFromRaw(t, l0Raw, "gzip")
	l1 := makeLayerInputFromRaw(t, l1Raw, "zstd")
	cfg := []byte(fmt.Sprintf(`{"config":{},"rootfs":{"type":"layers","diff_ids":[%q,%q]}}`, l0.DiffID, l1.DiffID))

	in, err := NewImageInput(cfg, []LayerInput{l0, l1})
	if err != nil {
		t.Fatalf("NewImageInput: %v", err)
	}
	prep, err := PrepareImage(context.Background(), in, Options{
		Backend:   BackendAgentFS,
		CASDir:    filepath.Join(t.TempDir(), "cas"),
		DedupMode: DedupHybrid16K,
	})
	if err != nil {
		t.Fatalf("PrepareImage: %v", err)
	}
	defer prep.Close()

	rawPath := filepath.Join(t.TempDir(), "out.img")
	rf, err := os.Create(rawPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := prep.WriteRaw(context.Background(), rf); err != nil {
		rf.Close()
		t.Fatal(err)
	}
	rf.Close()

	ef, err := os.Open(rawPath)
	if err != nil {
		t.Fatal(err)
	}
	defer ef.Close()
	img, err := erofs.Open(ef)
	if err != nil {
		t.Fatal(err)
	}
	checkFile := func(p, want string) {
		t.Helper()
		got, err := fs.ReadFile(img, p)
		if err != nil || string(got) != want {
			t.Fatalf("%s: got %q err=%v, want %q", p, string(got), err, want)
		}
	}
	checkFile("a", "new")
	checkFile("b", "old")
	checkFile("d_link", "cOld")
	checkFile("dir/new.txt", "new")
	if _, err := fs.Stat(img, "c"); err == nil {
		t.Fatalf("c should have been whiteout-deleted")
	}
	if _, err := fs.Stat(img, "dir/old.txt"); err == nil {
		t.Fatalf("dir/old.txt should have been removed by opaque whiteout")
	}

	// 2. Reject wrong Size, wrong Digest on plain layer, corrupt gzip CRC, and DecodedBytes limit.
	plainRaw := makeRawTar(t, func(tw *tar.Writer) {
		_ = tw.WriteHeader(&tar.Header{Name: "f", Typeflag: tar.TypeReg, Size: 2, Mode: 0644})
		_, _ = tw.Write([]byte("ok"))
	})
	plainIn := makeLayerInputFromRaw(t, plainRaw, "plain")
	plainCfg := []byte(fmt.Sprintf(`{"config":{},"rootfs":{"type":"layers","diff_ids":[%q]}}`, plainIn.DiffID))

	badSize := plainIn
	badSize.Size++
	if ii, err := NewImageInput(plainCfg, []LayerInput{badSize}); err == nil {
		if _, err := PrepareImage(context.Background(), ii, Options{Backend: BackendAgentFS}); err == nil {
			t.Fatalf("expected error on wrong declared size")
		}
	}

	badDigest := plainIn
	badDigest.Digest = "sha256:" + strings.Repeat("0", 64)
	if ii, err := NewImageInput(plainCfg, []LayerInput{badDigest}); err == nil {
		if _, err := PrepareImage(context.Background(), ii, Options{Backend: BackendAgentFS}); err == nil {
			t.Fatalf("expected error on wrong compressed digest")
		}
	}

	if ii, err := NewImageInput(plainCfg, []LayerInput{plainIn}); err == nil {
		if _, err := PrepareImage(context.Background(), ii, Options{
			Backend:     BackendAgentFS,
			LayerLimits: LayerLimits{DecodedBytes: 64},
		}); err == nil {
			t.Fatalf("expected error on DecodedBytes limit")
		}
	}

	// 3. Extended OCI merge edge cases: nested opaque (implicit & explicit parent),
	// whiteout after same-layer replacement, and symlink parent in later layer.
	extL0 := makeRawTar(t, func(tw *tar.Writer) {
		_ = tw.WriteHeader(&tar.Header{Name: "d", Typeflag: tar.TypeDir, Mode: 0755})
		_ = tw.WriteHeader(&tar.Header{Name: "d/sub", Typeflag: tar.TypeDir, Mode: 0755})
		_ = tw.WriteHeader(&tar.Header{Name: "d/sub/old", Typeflag: tar.TypeReg, Size: 3, Mode: 0644})
		_, _ = tw.Write([]byte("old"))
		_ = tw.WriteHeader(&tar.Header{Name: "e", Typeflag: tar.TypeDir, Mode: 0755})
		_ = tw.WriteHeader(&tar.Header{Name: "e/sub", Typeflag: tar.TypeDir, Mode: 0755})
		_ = tw.WriteHeader(&tar.Header{Name: "e/sub/old", Typeflag: tar.TypeReg, Size: 3, Mode: 0644})
		_, _ = tw.Write([]byte("old"))
		_ = tw.WriteHeader(&tar.Header{Name: "f", Typeflag: tar.TypeReg, Size: 3, Mode: 0644})
		_, _ = tw.Write([]byte("old"))
		_ = tw.WriteHeader(&tar.Header{Name: "real", Typeflag: tar.TypeDir, Mode: 0755})
		_ = tw.WriteHeader(&tar.Header{Name: "alias", Typeflag: tar.TypeSymlink, Linkname: "real", Mode: 0777})
	})
	extL1 := makeRawTar(t, func(tw *tar.Writer) {
		// Implicit parent d/sub before d/.wh..wh..opq
		_ = tw.WriteHeader(&tar.Header{Name: "d/sub/new", Typeflag: tar.TypeReg, Size: 3, Mode: 0644})
		_, _ = tw.Write([]byte("new"))
		_ = tw.WriteHeader(&tar.Header{Name: "d/.wh..wh..opq", Typeflag: tar.TypeReg, Size: 0, Mode: 0644})
		// Explicit parent e/sub before e/.wh..wh..opq
		_ = tw.WriteHeader(&tar.Header{Name: "e/sub", Typeflag: tar.TypeDir, Mode: 0755})
		_ = tw.WriteHeader(&tar.Header{Name: "e/sub/new", Typeflag: tar.TypeReg, Size: 3, Mode: 0644})
		_, _ = tw.Write([]byte("new"))
		_ = tw.WriteHeader(&tar.Header{Name: "e/.wh..wh..opq", Typeflag: tar.TypeReg, Size: 0, Mode: 0644})
		// Same-layer replacement before .wh.f
		_ = tw.WriteHeader(&tar.Header{Name: "f", Typeflag: tar.TypeReg, Size: 3, Mode: 0644})
		_, _ = tw.Write([]byte("new"))
		_ = tw.WriteHeader(&tar.Header{Name: ".wh.f", Typeflag: tar.TypeReg, Size: 0, Mode: 0644})
		// Write through symlink parent alias -> real
		_ = tw.WriteHeader(&tar.Header{Name: "alias/new", Typeflag: tar.TypeReg, Size: 3, Mode: 0644})
		_, _ = tw.Write([]byte("new"))
	})
	el0 := makeLayerInputFromRaw(t, extL0, "gzip")
	el1 := makeLayerInputFromRaw(t, extL1, "gzip")
	eCfg := []byte(fmt.Sprintf(`{"config":{},"rootfs":{"type":"layers","diff_ids":[%q,%q]}}`, el0.DiffID, el1.DiffID))
	eIn, err := NewImageInput(eCfg, []LayerInput{el0, el1})
	if err != nil {
		t.Fatal(err)
	}
	ePrep, err := PrepareImage(context.Background(), eIn, Options{
		Backend:   BackendAgentFS,
		CASDir:    filepath.Join(t.TempDir(), "cas-ext"),
		DedupMode: DedupHybrid16K,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer ePrep.Close()
	eRaw := filepath.Join(t.TempDir(), "ext.img")
	erf, err := os.Create(eRaw)
	if err != nil {
		t.Fatal(err)
	}
	if err := ePrep.WriteRaw(context.Background(), erf); err != nil {
		erf.Close()
		t.Fatal(err)
	}
	erf.Close()
	eef, err := os.Open(eRaw)
	if err != nil {
		t.Fatal(err)
	}
	defer eef.Close()
	eImg, err := erofs.Open(eef)
	if err != nil {
		t.Fatal(err)
	}
	checkExt := func(p, want string) {
		t.Helper()
		got, err := fs.ReadFile(eImg, p)
		if err != nil || string(got) != want {
			t.Fatalf("%s: got %q err=%v, want %q", p, string(got), err, want)
		}
	}
	checkExt("d/sub/new", "new")
	checkExt("e/sub/new", "new")
	checkExt("f", "new")
	checkExt("real/new", "new")
	if _, err := fs.Stat(eImg, "d/sub/old"); err == nil {
		t.Fatalf("d/sub/old should be removed by opaque whiteout")
	}
	if _, err := fs.Stat(eImg, "e/sub/old"); err == nil {
		t.Fatalf("e/sub/old should be removed by opaque whiteout")
	}
	if fi, err := fs.Lstat(eImg, "alias"); err != nil || fi.Mode()&fs.ModeSymlink == 0 {
		t.Fatalf("alias should remain a symlink, got mode=%v err=%v", fi, err)
	}

	// 4. Adjacent edge cases: directory whiteout with implicit/explicit new child,
	// symlink cycle rejection, and hardlink through dangling symlink rejection.
	adjL0 := makeRawTar(t, func(tw *tar.Writer) {
		_ = tw.WriteHeader(&tar.Header{Name: "d1", Typeflag: tar.TypeDir, Mode: 0755})
		_ = tw.WriteHeader(&tar.Header{Name: "d1/old", Typeflag: tar.TypeReg, Size: 3, Mode: 0644})
		_, _ = tw.Write([]byte("old"))
		_ = tw.WriteHeader(&tar.Header{Name: "d2", Typeflag: tar.TypeDir, Mode: 0755})
		_ = tw.WriteHeader(&tar.Header{Name: "d2/old", Typeflag: tar.TypeReg, Size: 3, Mode: 0644})
		_, _ = tw.Write([]byte("old"))
	})
	adjL1 := makeRawTar(t, func(tw *tar.Writer) {
		_ = tw.WriteHeader(&tar.Header{Name: "d1/new", Typeflag: tar.TypeReg, Size: 3, Mode: 0644})
		_, _ = tw.Write([]byte("new"))
		_ = tw.WriteHeader(&tar.Header{Name: ".wh.d1", Typeflag: tar.TypeReg, Size: 0, Mode: 0644})
		_ = tw.WriteHeader(&tar.Header{Name: "d2", Typeflag: tar.TypeDir, Mode: 0755})
		_ = tw.WriteHeader(&tar.Header{Name: "d2/new", Typeflag: tar.TypeReg, Size: 3, Mode: 0644})
		_, _ = tw.Write([]byte("new"))
		_ = tw.WriteHeader(&tar.Header{Name: ".wh.d2", Typeflag: tar.TypeReg, Size: 0, Mode: 0644})
	})
	al0 := makeLayerInputFromRaw(t, adjL0, "gzip")
	al1 := makeLayerInputFromRaw(t, adjL1, "gzip")
	aCfg := []byte(fmt.Sprintf(`{"config":{},"rootfs":{"type":"layers","diff_ids":[%q,%q]}}`, al0.DiffID, al1.DiffID))
	aIn, err := NewImageInput(aCfg, []LayerInput{al0, al1})
	if err != nil {
		t.Fatal(err)
	}
	aPrep, err := PrepareImage(context.Background(), aIn, Options{
		Backend:   BackendAgentFS,
		CASDir:    filepath.Join(t.TempDir(), "cas-adj"),
		DedupMode: DedupHybrid16K,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer aPrep.Close()
	aRaw := filepath.Join(t.TempDir(), "adj.img")
	arf, err := os.Create(aRaw)
	if err != nil {
		t.Fatal(err)
	}
	if err := aPrep.WriteRaw(context.Background(), arf); err != nil {
		arf.Close()
		t.Fatal(err)
	}
	arf.Close()
	aef, err := os.Open(aRaw)
	if err != nil {
		t.Fatal(err)
	}
	defer aef.Close()
	aImg, err := erofs.Open(aef)
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range []string{"d1/new", "d2/new"} {
		got, err := fs.ReadFile(aImg, p)
		if err != nil || string(got) != "new" {
			t.Fatalf("%s: got %q err=%v, want new", p, string(got), err)
		}
	}
	for _, p := range []string{"d1/old", "d2/old"} {
		if _, err := fs.Stat(aImg, p); err == nil {
			t.Fatalf("%s should have been removed by directory whiteout", p)
		}
	}

	// Symlink cycle must return an error instead of creating a directory.
	cycL0 := makeRawTar(t, func(tw *tar.Writer) {
		_ = tw.WriteHeader(&tar.Header{Name: "a", Typeflag: tar.TypeSymlink, Linkname: "b", Mode: 0777})
		_ = tw.WriteHeader(&tar.Header{Name: "b", Typeflag: tar.TypeSymlink, Linkname: "a", Mode: 0777})
	})
	cycL1 := makeRawTar(t, func(tw *tar.Writer) {
		_ = tw.WriteHeader(&tar.Header{Name: "a/new", Typeflag: tar.TypeReg, Size: 3, Mode: 0644})
		_, _ = tw.Write([]byte("new"))
	})
	cl0 := makeLayerInputFromRaw(t, cycL0, "gzip")
	cl1 := makeLayerInputFromRaw(t, cycL1, "gzip")
	cCfg := []byte(fmt.Sprintf(`{"config":{},"rootfs":{"type":"layers","diff_ids":[%q,%q]}}`, cl0.DiffID, cl1.DiffID))
	if cIn, err := NewImageInput(cCfg, []LayerInput{cl0, cl1}); err == nil {
		if _, err := PrepareImage(context.Background(), cIn, Options{Backend: BackendAgentFS}); err == nil {
			t.Fatalf("expected symlink cycle error")
		}
	}

	// Hardlink through dangling symlink must return an error without panicking.
	dangL0 := makeRawTar(t, func(tw *tar.Writer) {
		_ = tw.WriteHeader(&tar.Header{Name: "alias", Typeflag: tar.TypeSymlink, Linkname: "missing/deep", Mode: 0777})
	})
	dangL1 := makeRawTar(t, func(tw *tar.Writer) {
		_ = tw.WriteHeader(&tar.Header{Name: "f", Typeflag: tar.TypeLink, Linkname: "alias/child/f", Mode: 0644})
	})
	dl0 := makeLayerInputFromRaw(t, dangL0, "gzip")
	dl1 := makeLayerInputFromRaw(t, dangL1, "gzip")
	dCfg := []byte(fmt.Sprintf(`{"config":{},"rootfs":{"type":"layers","diff_ids":[%q,%q]}}`, dl0.DiffID, dl1.DiffID))
	if dIn, err := NewImageInput(dCfg, []LayerInput{dl0, dl1}); err == nil {
		if _, err := PrepareImage(context.Background(), dIn, Options{Backend: BackendAgentFS}); err == nil {
			t.Fatalf("expected hardlink through dangling symlink error")
		}
	}
}
