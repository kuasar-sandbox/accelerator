package chunker

import (
	"bytes"
	"io"
	"math/rand"
	"testing"
	"testing/iotest"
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

type stalledCDCReader struct{ calls int }

func (r *stalledCDCReader) Read([]byte) (int, error) {
	r.calls++
	if r.calls > 100 {
		return 0, io.EOF // bound the test even if the reader stops detecting stalls
	}
	return 0, nil
}

func TestCDCShortReadTail(t *testing.T) {
	input := bytes.Repeat([]byte{0x31}, 3*4096+17)
	// Return EOF alongside bytes on the last short read.
	r := iotest.DataErrReader(io.MultiReader(bytes.NewReader(input[:4096]), bytes.NewReader(input[4096:])))
	calls := 0
	err := chunkCDC(r, 16<<10, 64<<10, 128<<10, func(c ChunkResult) error {
		calls++
		if c.Offset != 0 || !bytes.Equal(c.Data, input) {
			t.Errorf("unexpected tail at %d of size %d", c.Offset, c.Size)
		}
		return nil
	})
	if err != nil || calls != 1 {
		t.Fatalf("got %d callbacks and %v, want one complete tail", calls, err)
	}
}

func TestCDCRefillErrors(t *testing.T) {
	for _, tc := range []struct {
		name string
		r    io.Reader
		want error
	}{
		{"truncated", io.MultiReader(bytes.NewReader([]byte{1}), iotest.ErrReader(io.ErrUnexpectedEOF)), io.ErrUnexpectedEOF},
		{"full window with error", iotest.DataErrReader(io.MultiReader(bytes.NewReader(make([]byte, 64<<10)), iotest.ErrReader(io.ErrUnexpectedEOF))), io.ErrUnexpectedEOF},
		{"no progress", &stalledCDCReader{}, io.ErrNoProgress},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := chunkCDC(tc.r, 8<<10, 32<<10, 64<<10, func(c ChunkResult) error {
				t.Fatalf("unexpected callback for %d bytes", c.Size)
				return nil
			})
			if err != tc.want {
				t.Fatalf("err = %v, want %v", err, tc.want)
			}
		})
	}
}
