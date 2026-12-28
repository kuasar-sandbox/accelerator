//go:build linux

package flatten

import (
	"bytes"
	"context"
	"fmt"
	"io/fs"
	"math/rand"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	erofs "github.com/kuasar-sandbox/go-erofs"
)

func TestParallelPlanMixedFiles(t *testing.T) {
	old := runtime.GOMAXPROCS(1)
	defer runtime.GOMAXPROCS(old)
	root := t.TempDir()
	files := map[string][]byte{}
	rng := rand.New(rand.NewSource(1227))
	for i := 0; i < 140; i++ {
		b := make([]byte, (i*859)%9503)
		rng.Read(b)
		files[fmt.Sprintf("file-%03d", i)] = b
	}
	// The large file starts with a whole batch of already-seen blocks.
	repeated := bytes.Repeat([]byte("abcd"), planReadBatch/4)
	files["file-000-a"] = repeated[:4096]
	files["file-000-b"] = append(repeated, bytes.Repeat([]byte("xy"), planReadBatch+17)...)
	for name, b := range files {
		if err := os.WriteFile(filepath.Join(root, name), b, 0600); err != nil {
			t.Fatal(err)
		}
	}
	var first []byte
	for _, n := range []int{1, 2, 4, 8} {
		runtime.GOMAXPROCS(n)
		p, err := PrepareDir(context.Background(), root, Options{TmpDir: t.TempDir()}, DirOptions{})
		if err != nil {
			t.Fatal(err)
		}
		var buf bytes.Buffer
		err = p.WriteRaw(context.Background(), &buf)
		if closeErr := p.Close(); err != nil || closeErr != nil {
			t.Fatal(err, closeErr)
		}
		if first != nil && !bytes.Equal(first, buf.Bytes()) {
			t.Fatal("non-deterministic plan")
		}
		first = buf.Bytes()
		img, err := erofs.Open(bytes.NewReader(first))
		if err != nil {
			t.Fatal(err)
		}
		for name, b := range files {
			got, err := fs.ReadFile(img, name)
			if err != nil || !bytes.Equal(b, got) {
				t.Fatalf("%d workers: %s differs, %v", n, name, err)
			}
		}
	}
}

func TestParallelChunkCorruption(t *testing.T) {
	old := runtime.GOMAXPROCS(8)
	defer runtime.GOMAXPROCS(old)
	for _, tc := range []struct {
		name              string
		blocks, bad, want int
	}{
		{"first batch", 64, 51, 0},
		{"second batch", 128, 79, 64 * planBlockSize},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, root, _, _ := makePlanFixture(t, false)
			// The fixture's first 300 blocks are unique and in payload order.
			payload, err := os.ReadFile(filepath.Join(root, "payload"))
			if err != nil {
				t.Fatal(err)
			}
			if _, err := p.record(0); err != nil {
				t.Fatal(err)
			}
			// Damage the cached digest, leaving the source bytes intact.
			p.recordPage[tc.bad*planRecordSize+32] ^= 1
			dst := bytes.Repeat([]byte{0xad}, tc.blocks*planBlockSize)
			before := bytes.Clone(dst)
			n, err := p.ReadAt(context.Background(), dst, p.dataStart)
			if n != tc.want || err == nil || !strings.Contains(err.Error(), "digest mismatch") {
				t.Fatalf("read returned %d bytes, %v; want %d and digest mismatch", n, err, tc.want)
			}
			if !bytes.Equal(dst[:n], payload[:n]) {
				t.Fatal("verified prefix differs from source")
			}
			if !bytes.Equal(dst[n:], before[n:]) {
				t.Fatal("failed batch modified destination")
			}
		})
	}
}

func TestParallelArtifactIdentity(t *testing.T) {
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(1))
	root := t.TempDir()
	data := make([]byte, 2*planReadBatch+73)
	rand.New(rand.NewSource(271)).Read(data)
	if err := os.WriteFile(filepath.Join(root, "payload"), data, 0600); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	p, err := PrepareDir(ctx, root, Options{TmpDir: t.TempDir()}, DirOptions{ConfigJSON: []byte(`{"Env":["MODE=test"]}`)})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := p.Close(); err != nil {
			t.Error(err)
		}
	}()
	var first []byte
	var firstScheme, firstID string
	for i, n := range []int{1, 2, 3, 8, 1} {
		runtime.GOMAXPROCS(n)
		var out bytes.Buffer
		scheme, id, err := p.WriteArtifact(ctx, &out, "image")
		if err != nil {
			t.Fatal(err)
		}
		if first == nil {
			first, firstScheme, firstID = out.Bytes(), scheme, id
		} else if scheme != firstScheme || id != firstID || !bytes.Equal(first, out.Bytes()) {
			t.Fatalf("GOMAXPROCS=%d: artifact or identity changed", n)
		}
		if p.plan.serialVerify || (p.plan.verify != nil) != (i >= 2) {
			t.Fatalf("GOMAXPROCS=%d: unexpected verification state after write %d", n, i)
		}
	}
}

func TestParallelVerificationWorkspace(t *testing.T) {
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(2))
	p, _, _, _ := makePlanFixture(t, false)
	buf := make([]byte, 16*planBlockSize)
	for _, blocks := range []int{15, 16} {
		b := buf[:blocks*planBlockSize]
		if n, err := p.ReadAt(context.Background(), b, p.dataStart); err != nil || n != len(b) {
			t.Fatal(n, err)
		}
		if (p.verify != nil) != (blocks == 16) {
			t.Fatalf("unexpected workspace for %d blocks", blocks)
		}
	}
}
