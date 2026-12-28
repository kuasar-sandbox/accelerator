//go:build linux

package flatten

import (
	"context"
	"fmt"
	"io"
	"math/rand"
	"os"
	"path/filepath"
	"testing"
)

const benchBytes = 32 << 20

// Keep logical input size fixed. The repeated case cycles through 16 blocks.
func batchFixture(b *testing.B, shape string) string {
	b.Helper()
	dir := b.TempDir()
	data := make([]byte, benchBytes)
	rng := rand.New(rand.NewSource(271))
	rng.Read(data)
	if shape == "repeated" {
		for off := 16 * planBlockSize; off < len(data); off *= 2 {
			copy(data[off:], data[:off])
		}
	}
	step := len(data)
	if shape == "small" {
		step = planBlockSize
	}
	for off := 0; off < len(data); off += step {
		if err := os.WriteFile(filepath.Join(dir, fmt.Sprintf("%08d", off)), data[off:off+step], 0600); err != nil {
			b.Fatal(err)
		}
	}
	return dir
}

func BenchmarkBatchExport(b *testing.B) {
	for _, shape := range []string{"large", "small", "repeated"} {
		b.Run(shape, func(b *testing.B) {
			root := batchFixture(b, shape)
			opts := Options{TmpDir: b.TempDir()}
			ctx := context.Background()
			b.SetBytes(benchBytes)
			b.ReportAllocs()
			for b.Loop() {
				p, err := PrepareDir(ctx, root, opts, DirOptions{})
				if err != nil {
					b.Fatal(err)
				}
				_, _, err = p.WriteArtifact(ctx, io.Discard, "image")
				if closeErr := p.Close(); err != nil || closeErr != nil {
					b.Fatal(err, closeErr)
				}
			}
		})
	}
}

// Exclude planning and tarstream hashing. Sweep sequentially through the
// planned payload so reads cross the reader's cache boundaries.
func BenchmarkBatchReadAt(b *testing.B) {
	root := batchFixture(b, "large")
	ctx := context.Background()
	p, err := PrepareDir(ctx, root, Options{TmpDir: b.TempDir()}, DirOptions{})
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() {
		if err := p.Close(); err != nil {
			b.Error(err)
		}
	})
	for _, blocks := range []int{8, 15, 16, 32, 64} {
		b.Run(fmt.Sprintf("blocks=%d", blocks), func(b *testing.B) {
			buf := make([]byte, blocks*planBlockSize)
			size := uint64(len(buf))
			b.SetBytes(int64(size))
			b.ReportAllocs()
			var off uint64
			for b.Loop() {
				if off+size > p.plan.dataLength {
					off = 0
				}
				if n, err := p.plan.ReadAt(ctx, buf, p.plan.dataStart+off); err != nil || n != len(buf) {
					b.Fatal(n, err)
				}
				off += size
			}
		})
	}
}
