package tarstream

import (
	"bytes"
	"context"
	"errors"
	"io"
	"runtime"
	"testing"

	"github.com/kuasar-sandbox/accelerator/internal/tarstreamio"
	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
)

func TestPipelinedIdentity(t *testing.T) {
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(4))
	data := make([]byte, 11*copyBufSize+81)
	for i := range data {
		data[i] = byte(i/copyBufSize + 1)
	}
	src, err := sparse.NewSource(bytes.NewReader(data), uint64(len(data)), []sparse.Extent{{Offset: copyBufSize + 4096, Size: 4096}})
	if err != nil {
		t.Fatal(err)
	}
	var serial, parallel bytes.Buffer
	ctx := context.Background()
	scheme, id, err := WriteTo(ctx, &serial, "test", src)
	if err != nil {
		t.Fatal(err)
	}
	gotScheme, gotID, err := WriteTo(ctx, tarstreamio.PipelinedWriter{Writer: &parallel}, "test", src)
	if err != nil {
		t.Fatal(err)
	}
	if gotScheme != scheme || gotID != id || !bytes.Equal(serial.Bytes(), parallel.Bytes()) {
		t.Fatal("pipeline changed artifact or identity")
	}
}

type payloadFailureWriter struct {
	bytes.Buffer
	cancel context.CancelFunc
}

func (w *payloadFailureWriter) Write(data []byte) (int, error) {
	if w.Len() >= copyBufSize {
		if w.cancel == nil {
			return 0, io.ErrClosedPipe
		}
		w.cancel()
	}
	return w.Buffer.Write(data)
}

func TestPipelinedFailure(t *testing.T) {
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(4))
	veto := errors.New("commit veto")
	for _, want := range []error{veto, io.ErrClosedPipe, context.Canceled} {
		t.Run(want.Error(), func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			w := &payloadFailureWriter{}
			var dst io.Writer = w
			if want == context.Canceled {
				w.cancel = cancel
			}
			if want == veto {
				dst = &w.Buffer
			}
			src := &commitSource{size: 5*copyBufSize + 81, kind: sparse.Data}
			_, id, err := WriteTo(ctx, tarstreamio.PipelinedWriter{Writer: dst}, "test", src, WithBeforeCommit(func(context.Context) error {
				if want != veto || src.read != src.size {
					t.Fatal("premature commit")
				}
				return veto
			}))
			if !errors.Is(err, want) || id != "" || bytes.Contains(w.Bytes(), []byte(DigestMarkerPrefix)) {
				t.Fatalf("expected %v without digest, got %v, %q", want, err, id)
			}
		})
	}
}

func TestPipelinedHashFailure(t *testing.T) {
	src := &commitSource{size: 5 * copyBufSize, kind: sparse.Data}
	plan, err := makeWritePlan("test", src)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	// Force the accumulator to reject a chunk, including the final handoff.
	for _, n := range []int64{0, 4 * copyBufSize} {
		acc := plan.accumulator(ctx)
		acc.extents = []extent{{Size: n + 1}}
		if err := plan.copyPayload(ctx, io.Discard, src, acc); !errors.Is(err, io.ErrShortWrite) {
			t.Fatalf("hash failure: %v", err)
		}
		src.read = 0
	}
}
