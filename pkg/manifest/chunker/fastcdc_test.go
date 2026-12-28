package chunker

import (
	"bytes"
	"math/rand"
	"testing"
)

func TestCDCRefillPreservesChunks(t *testing.T) {
	const lo, avg, hi = 8 << 10, 32 << 10, 64 << 10
	input := make([]byte, 2*readBufSize+hi+37)
	rand.New(rand.NewSource(42)).Read(input)
	clear(input[readBufSize-hi : readBufSize+hi])
	var chunks []ChunkResult
	err := chunkCDC(bytes.NewReader(input), lo, avg, hi, func(c ChunkResult) error {
		chunks = append(chunks, c)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}

	// Use the original bytes as the cut window. Checking retained results
	// after the last refill also catches aliases into the scratch buffer.
	masks := deriveMasks(lo, avg, hi)
	off := 0
	for i, c := range chunks {
		if off >= len(input) {
			t.Fatalf("extra chunk %d", i)
		}
		n := cdcCutPoint(input[off:min(off+hi, len(input))], lo, avg, hi, masks)
		if c.Offset != uint64(off) || c.Size != uint32(n) {
			t.Fatalf("chunk %d at %d size %d, want offset %d size %d", i, c.Offset, c.Size, off, n)
		}
		want := input[off : off+n]
		if c.IsZero != isAllZero(want) || (c.IsZero && c.Data != nil) || (!c.IsZero && !bytes.Equal(c.Data, want)) {
			t.Fatalf("chunk %d differs from input at %d", i, off)
		}
		off += n
	}
	if off != len(input) {
		t.Fatalf("covered %d of %d bytes", off, len(input))
	}
}

func BenchmarkCDCRefill(b *testing.B) {
	input := make([]byte, 2*readBufSize)
	rand.New(rand.NewSource(42)).Read(input)
	for _, tc := range []struct {
		name string
		avg  uint32
	}{
		{"32KiB", 32 << 10}, {"512KiB", 512 << 10},
	} {
		b.Run(tc.name, func(b *testing.B) {
			b.SetBytes(int64(len(input)))
			b.ReportAllocs()
			for b.Loop() {
				if err := chunkCDC(bytes.NewReader(input), tc.avg/4, tc.avg, tc.avg*2, func(ChunkResult) error { return nil }); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
