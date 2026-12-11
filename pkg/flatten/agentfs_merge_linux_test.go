//go:build linux

package flatten

import (
	"archive/tar"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	erofs "github.com/kuasar-sandbox/go-erofs"
)

func TestAgentFSMergeMatchesNative(t *testing.T) {
	type entry struct {
		name  string
		kind  byte
		value string
	}
	tests := []struct {
		name      string
		layers    [][]entry
		wantError bool
	}{
		{"whiteout under missing parents", [][]entry{{
			{"keep", tar.TypeReg, "keep"}, {"missing/deep/.wh.old", tar.TypeReg, ""},
			{"opaque/.wh..wh..opq", tar.TypeReg, ""},
		}}, false},
		{"whiteout under non-directory", [][]entry{
			{{"keep", tar.TypeReg, "keep"}}, {{"keep/.wh.old", tar.TypeReg, ""}},
		}, false},
		{"directory whiteout preserves upper subtree", [][]entry{
			{{"d", tar.TypeDir, ""}, {"d/sub", tar.TypeDir, ""}, {"d/sub/old", tar.TypeReg, "old"}},
			{{"d/sub/new", tar.TypeReg, "new"}, {".wh.d", tar.TypeReg, ""}},
		}, false},
		{"opaque removes lower subtree through symlink", [][]entry{
			{{"real", tar.TypeDir, ""}, {"real/sub", tar.TypeDir, ""}, {"real/sub/old", tar.TypeReg, "old"}, {"alias", tar.TypeSymlink, "/real"}},
			{{"alias/sub/new", tar.TypeReg, "new"}, {"alias/.wh..wh..opq", tar.TypeReg, ""}},
		}, false},
		{"hardlinked symlink resolves as directory parent", [][]entry{
			{{"real", tar.TypeDir, ""}, {"real/existing", tar.TypeReg, "old"}, {"sym", tar.TypeSymlink, "real"}, {"alias", tar.TypeLink, "sym"}},
			{{"alias/new", tar.TypeReg, "new"}},
		}, false},
		{"cancelled symlink target components create no directory", [][]entry{
			{{"real", tar.TypeDir, ""}, {"real/existing", tar.TypeReg, "old"}, {"alias", tar.TypeSymlink, "missing/../real"}},
			{{"alias/new", tar.TypeReg, "new"}},
		}, false},
		{"hardlink through simplified link target", [][]entry{{
			{"real", tar.TypeDir, ""}, {"real/f", tar.TypeReg, "data"}, {"alias", tar.TypeSymlink, "absent/../real"}, {"copy", tar.TypeLink, "alias/f"},
		}}, false},
		{"hardlink to later entry", [][]entry{{
			{"alias", tar.TypeLink, "target"}, {"target", tar.TypeReg, "new"},
		}}, true},
		{"hardlink to directory", [][]entry{{
			{"target", tar.TypeDir, ""}, {"alias", tar.TypeLink, "target"},
		}}, true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var layers []LayerInput
			var ids []string
			for _, entries := range tc.layers {
				var entriesForTar []layerEntry
				for _, e := range entries {
					h := layerEntry{name: e.name, kind: e.kind}
					switch e.kind {
					case tar.TypeReg:
						h.body = e.value
					case tar.TypeDir:
						h.mode = 0750
					default:
						h.link = e.value
						h.mode = 0777
					}
					entriesForTar = append(entriesForTar, h)
				}
				raw := testLayerTar(t, entriesForTar...)
				in := makeLayerInputFromRaw(t, raw, "gzip")
				layers, ids = append(layers, in), append(ids, in.DiffID)
			}
			config, err := json.Marshal(map[string]any{"config": map[string]any{}, "rootfs": map[string]any{"type": "layers", "diff_ids": ids}})
			if err != nil {
				t.Fatal(err)
			}
			in, err := NewImageInput(config, layers)
			if err != nil {
				t.Fatal(err)
			}
			var want map[string]agentFSMergeSnapshotEntry
			for _, backend := range []FlattenBackend{BackendNative, BackendAgentFS} {
				p, err := PrepareImage(context.Background(), in, Options{Backend: backend, TmpDir: t.TempDir()})
				if tc.wantError {
					if err == nil {
						p.Close()
						t.Errorf("%s accepted an invalid hardlink", backend)
					}
					continue
				}
				if err != nil {
					t.Fatalf("%s: %v", backend, err)
				}
				defer p.Close()
				got := snapshotAgentFSMerge(t, p)
				if backend == BackendNative {
					want = got
					continue
				}
				if !reflect.DeepEqual(got, want) {
					t.Errorf("AgentFS tree: %+v\n native tree: %+v", got, want)
				}
			}
		})
	}
}

type agentFSMergeSnapshotEntry struct {
	mode  fs.FileMode
	value string
	nlink int
}

func snapshotAgentFSMerge(t *testing.T, p *PreparedImage) map[string]agentFSMergeSnapshotEntry {
	t.Helper()
	f, err := os.Create(filepath.Join(t.TempDir(), "root.erofs"))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if err := p.WriteRaw(context.Background(), f); err != nil {
		t.Fatal(err)
	}
	im, err := erofs.Open(f)
	if err != nil {
		t.Fatal(err)
	}
	entries := make(map[string]agentFSMergeSnapshotEntry)
	err = fs.WalkDir(im, ".", func(name string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		e := agentFSMergeSnapshotEntry{mode: info.Mode()}
		e.nlink = info.Sys().(*erofs.Stat).Nlink
		switch {
		case info.Mode().IsRegular():
			b, err := fs.ReadFile(im, name)
			if err != nil {
				return err
			}
			e.value = string(b)
		case info.Mode()&fs.ModeSymlink != 0:
			e.value, err = fs.ReadLink(im, name)
			if err != nil {
				return err
			}
		}
		entries[name] = e
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return entries
}

func TestAgentFSCacheMetadataBudget(t *testing.T) {
	raw := testLayerTar(t, layerEntry{name: "files/a", body: "ok"})
	in := makeLayerInputFromRaw(t, raw, "gzip")
	spec := AgentFSLayerSpec{Digest: in.Digest, Layer: &in}
	ctx := context.Background()
	dir := t.TempDir()
	open := func() *AgentFSLayerCAS {
		c, err := OpenAgentFSLayerCAS(dir)
		if err != nil {
			t.Fatal(err)
		}
		return c
	}
	c := open()
	limited := spec
	limited.Limits.MetadataBytes = 8 << 20
	if _, _, _, err := c.EnsureLayer(ctx, limited); err == nil {
		t.Error("cold read exceeded metadata budget")
	}
	if _, _, _, err := c.EnsureLayer(ctx, spec); err != nil {
		t.Fatal(err)
	}
	for _, cache := range []*AgentFSLayerCAS{c, open()} {
		if _, _, _, err := cache.EnsureLayer(ctx, limited); err == nil {
			t.Error("cached layer exceeded metadata budget")
		}
		if _, _, hit, err := cache.EnsureLayer(ctx, spec); err != nil || !hit {
			t.Fatalf("valid reuse: hit=%v err=%v", hit, err)
		}
	}
}

func TestAgentFSCacheRetry(t *testing.T) {
	ctx := context.Background()
	raw := testLayerTar(t, layerEntry{name: "data", body: "ok"})
	for _, tc := range []string{"plain stream digest", "gzip blob digest", "close error"} {
		t.Run(tc, func(t *testing.T) {
			dir := t.TempDir()
			c, err := OpenAgentFSLayerCAS(dir)
			if err != nil {
				t.Fatal(err)
			}
			data := raw
			if tc == "gzip blob digest" {
				data, _ = encodedLayer(t, "gzip", raw)
			}
			spec := AgentFSLayerSpec{Digest: layerHash(data)}
			blob := filepath.Join(dir, "input")
			setInput := func(b []byte, closeErr error) {
				if tc == "gzip blob digest" {
					if err := os.WriteFile(blob, b, 0600); err != nil {
						t.Fatal(err)
					}
					spec.BlobPath = blob
				} else {
					spec.Open = func(context.Context) (io.ReadCloser, error) {
						return &observedBody{Reader: bytes.NewReader(b), closeErr: closeErr}, nil
					}
				}
			}
			if tc == "close error" {
				setInput(data, errors.New("close failed"))
			} else {
				other := testLayerTar(t, layerEntry{name: "other", body: "other"})
				if tc == "gzip blob digest" {
					other, _ = encodedLayer(t, "gzip", other)
				}
				setInput(other, nil)
			}
			if _, _, _, err := c.EnsureLayer(ctx, spec); err == nil {
				t.Error("accepted incomplete or mismatched input")
			}
			setInput(data, nil)
			m, _, hit, err := c.EnsureLayer(ctx, spec)
			if err != nil || hit || m.DiffID != layerHash(raw) {
				t.Fatalf("expected fresh successful retry: hit=%v err=%v", hit, err)
			}
		})
	}
}

type agentFSCompletionBody struct {
	*observedBody
	complete func(bool) error
}

func (b *agentFSCompletionBody) CompleteLayer(ok bool) error { return b.complete(ok) }

func TestAgentFSCompletionBeforePublish(t *testing.T) {
	raw := testLayerTar(t, layerEntry{name: "f", body: "hello"})
	c, err := OpenAgentFSLayerCAS(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	failed := errors.New("completion failed")
	calls := 0
	spec := AgentFSLayerSpec{Digest: layerHash(raw), Open: func(context.Context) (io.ReadCloser, error) {
		b := &observedBody{Reader: bytes.NewReader(raw)}
		return &agentFSCompletionBody{b, func(ok bool) error {
			calls++
			if !ok || b.closed.Load() != 1 {
				t.Errorf("verified=%v closes=%d", ok, b.closed.Load())
			}
			if calls == 1 {
				return failed
			}
			return nil
		}}, nil
	}}
	if _, _, _, err := c.EnsureLayer(ctx, spec); !errors.Is(err, failed) {
		t.Fatalf("completion error: %v", err)
	}
	for _, wantHit := range []bool{false, true} {
		if _, _, hit, err := c.EnsureLayer(ctx, spec); err != nil || hit != wantHit {
			t.Fatalf("hit=%v want=%v err=%v", hit, wantHit, err)
		}
	}
	if calls != 2 {
		t.Fatalf("got %d completions, want two", calls)
	}
}

func TestAgentFSDedupBoundaries(t *testing.T) {
	// Repeated strides, an unaligned last page and whole-file duplicates.
	pattern := bytes.Repeat([]byte("0123456789abcdef"), (1<<20)/16+4097)
	var entries []layerEntry
	for _, size := range []int{0, 4095, 4096, 4097, 16383, 16384, 16385, 65535, 65536, 65537, 1<<20 + 3, 1<<20 + 3} {
		entries = append(entries, layerEntry{name: fmt.Sprintf("f%d", len(entries)), body: string(pattern[:size])})
	}
	in := makeLayerInputFromRaw(t, testLayerTar(t, entries...), "gzip")
	cfg := []byte(fmt.Sprintf(`{"config":{},"rootfs":{"type":"layers","diff_ids":[%q]}}`, in.DiffID))
	image, err := NewImageInput(cfg, []LayerInput{in})
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	var plainSize int64
	for _, mode := range []AgentFSDedupMode{DedupOff, DedupHybrid16K, DedupHybrid64K, DedupParallel4K} {
		t.Run("mode="+string(mode), func(t *testing.T) {
			p, err := PrepareImage(context.Background(), image, Options{Backend: BackendAgentFS, CASDir: dir, DedupMode: mode})
			if err != nil {
				t.Fatal(err)
			}
			defer p.Close()
			tree := snapshotAgentFSMerge(t, p)
			for _, e := range entries {
				got, ok := tree[e.name]
				if !ok || got.value != e.body {
					t.Errorf("wrong content for %s (%d bytes)", e.name, len(e.body))
				}
			}
			st, err := p.erofsFile.Stat()
			if err != nil {
				t.Fatal(err)
			}
			if mode == DedupOff {
				plainSize = st.Size()
			} else if st.Size() >= plainSize {
				t.Errorf("dedup size %d, without dedup %d", st.Size(), plainSize)
			}
		})
	}
}
