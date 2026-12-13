package tarstream

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"testing"

	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
)

func preparedDense(t *testing.T, r io.ReaderAt, n uint64) sparse.Source {
	t.Helper()
	src, err := sparse.NewSource(r, n, nil)
	if err != nil {
		t.Fatal(err)
	}
	return src
}

func TestPreparedMatchesCanonicalEncoding(t *testing.T) {
	ctx := context.Background()
	fixture, body := presenceFixture(t)
	legacy, err := os.ReadFile("testdata/legacy-presence-zero.tar")
	if err != nil {
		t.Fatal(err)
	}
	old, _, err := SourceAt(bytes.NewReader(legacy), int64(len(legacy)), "disk")
	if err != nil {
		t.Fatal(err)
	}
	partial := bytes.Repeat([]byte{0x7a}, copyBufSize+7)
	for _, test := range []struct {
		label string
		src   sparse.Source
		body  []byte
	}{
		{"empty", preparedDense(t, bytes.NewReader(nil), 0), nil},
		{"partial", preparedDense(t, bytes.NewReader(partial), uint64(len(partial))), partial},
		{"presence", fixture, body},
		{"legacy", old, body},
	} {
		t.Run(test.label, func(t *testing.T) {
			p, err := Prepare(ctx, "/./disk", test.src, 0)
			if err != nil {
				t.Fatal(err)
			}
			if p.Name() != "disk" || p.Size() != uint64(len(test.body)) {
				t.Fatal(p.Name(), p.Size())
			}
			if _, ok := p.TarStreamDigest("other"); ok {
				t.Fatal("reused a digest under the wrong name")
			}
			for _, encrypted := range []bool{false, true} {
				var write []WriteOption
				var read []ReadOption
				if encrypted {
					codec := WithCodec(&optionTestCodec{}, true)
					write = append(write, codec)
					read = append(read, codec)
				}
				var regular, prepared bytes.Buffer
				wantScheme, wantDigest, err := WriteTo(ctx, &regular, "disk", test.src, write...)
				if err != nil {
					t.Fatal(err)
				}
				scheme, digest, err := p.CarrierDigest(write...)
				if err != nil || scheme != wantScheme || digest != wantDigest {
					t.Fatalf("identity %s %s, expected %s %s: %v", scheme, digest, wantScheme, wantDigest, err)
				}
				plan, err := p.Plan(ctx, write...)
				if err != nil {
					t.Fatal(err)
				}
				if plan.Size() != int64(regular.Len()) {
					t.Fatal(plan.Size(), regular.Len())
				}
				if err := plan.WriteTo(ctx, &prepared); err != nil {
					t.Fatal(err)
				}
				if int64(prepared.Len()) != plan.Size() || (!encrypted && !bytes.Equal(regular.Bytes(), prepared.Bytes())) {
					t.Fatal("wrong carrier bytes or size")
				}
				read = append(read, WithExpectedDigest(scheme, digest))
				opened, _, err := SourceFrom(readerOnly{bytes.NewReader(prepared.Bytes())}, "disk", read...)
				if err != nil {
					t.Fatal(err)
				}
				if len(test.body) != 0 {
					data := make([]byte, len(test.body))
					if _, err := opened.ReadAt(ctx, data, 0); err != nil || !bytes.Equal(data, test.body) {
						t.Fatal(err)
					}
				}
			}
		})
	}
}

type preparedMeter struct {
	*bytes.Reader
	read int
}

func (m *preparedMeter) ReadAt(b []byte, off int64) (int, error) {
	n, err := m.Reader.ReadAt(b, off)
	m.read += n
	return n, err
}

type preparedDeclaration struct {
	sparse.Source
	IdentityProvider
	calls int
}

func (s *preparedDeclaration) PayloadCommitment() (uint64, [32]byte, bool) {
	s.calls++
	return s.IdentityProvider.PayloadCommitment()
}

func TestPreparedReadBudget(t *testing.T) {
	ctx := context.Background()
	const payload = 2*copyBufSize + 47
	const tail = "replacement metadata"
	data := append(bytes.Repeat([]byte{0x11}, payload), tail...)
	m := &preparedMeter{Reader: bytes.NewReader(data)}
	raw := segmentedDenseSource{Source: preparedDense(t, m, uint64(len(data))), payloadSize: payload}
	base, err := Prepare(ctx, "disk", raw, 0)
	if err != nil || m.read != len(data) {
		t.Fatal(err, m.read)
	}
	for _, name := range []string{"disk", "image"} {
		m.read = 0
		src := &preparedDeclaration{Source: raw, IdentityProvider: base}
		p, err := Prepare(ctx, name, src, 0)
		if err != nil {
			t.Fatal(err)
		}
		want := 0
		if name != "disk" {
			want = len(tail)
		}
		if _, _, err := p.CarrierDigest(); err != nil {
			t.Fatal(err)
		}
		plan, err := p.Plan(ctx)
		if err != nil || m.read != want || src.calls != 1 {
			t.Fatal(err, m.read, want, src.calls)
		}
		var output bytes.Buffer
		if err := plan.WriteTo(ctx, &output); err != nil || m.read != want+len(data) || src.calls != 1 {
			t.Fatal(err, m.read, src.calls)
		}
		var expected bytes.Buffer
		if _, _, err := WriteTo(ctx, &expected, name, raw); err != nil || !bytes.Equal(output.Bytes(), expected.Bytes()) {
			t.Fatal("changed name or payload", err)
		}
	}
}

type preparedZeroWriter struct{}

func (preparedZeroWriter) Write([]byte) (int, error) { return 0, nil }

func TestPreparedFailures(t *testing.T) {
	ctx := context.Background()
	src := &commitSource{size: 4096, kind: sparse.Data}
	badBoundary := segmentedDenseSource{Source: src, payloadSize: src.size + 1}
	for _, bad := range []sparse.Source{nil, badBoundary, (*commitSource)(nil)} {
		if _, err := Prepare(ctx, "disk", bad, 0); !errors.Is(err, ErrInvalidDigest) {
			t.Fatal(err)
		}
	}
	for _, name := range []string{"./", presenceName, DigestMarkerPrefix + "bad"} {
		if _, err := Prepare(ctx, name, src, 0); !errors.Is(err, ErrInvalidDigest) {
			t.Fatal(err)
		}
	}
	if _, err := Prepare(ctx, "disk", src, 1); err == nil || src.read != 0 {
		t.Fatal(err, src.read)
	}
	p, err := Prepare(ctx, "disk", src, 0)
	if err != nil {
		t.Fatal(err)
	}
	src.read = 0
	check := WithIdentityCheck(func([32]byte) error { t.Fatal("measured callback invoked"); return nil })
	if _, err := p.Plan(ctx, check); !errors.Is(err, ErrInvalidOption) {
		t.Fatal(err)
	}
	if _, _, err := p.CarrierDigest(check); !errors.Is(err, ErrInvalidOption) {
		t.Fatal(err)
	}
	if _, err := p.Plan(ctx, WithIndexMemoryLimit(1)); err == nil {
		t.Fatal("ignored memory limit")
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := Prepare(cancelled, "disk", src, 0); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if _, err := p.Plan(cancelled); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	for _, encrypted := range []bool{false, true} {
		calls := 0
		failed := errors.New("commit refused")
		opts := []WriteOption{WithBeforeCommit(func(context.Context) error {
			calls++
			if src.read != src.size {
				t.Fatal("premature commit")
			}
			return failed
		})}
		if encrypted {
			opts = append(opts, WithCodec(&optionTestCodec{}, true))
		}
		if _, _, err := p.CarrierDigest(opts...); !errors.Is(err, ErrInvalidOption) {
			t.Fatal(err)
		}
		plan, err := p.Plan(ctx, opts...)
		if err != nil {
			t.Fatal(err)
		}
		if err := plan.WriteTo(cancelled, io.Discard); !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
		if err := plan.WriteTo(ctx, preparedZeroWriter{}); !errors.Is(err, io.ErrShortWrite) {
			t.Fatal(err)
		}
		src.err = io.ErrUnexpectedEOF
		if err := plan.WriteTo(ctx, io.Discard); !errors.Is(err, io.ErrUnexpectedEOF) || calls != 0 {
			t.Fatal(err, calls)
		}
		src.err = nil
		var b bytes.Buffer
		if err := plan.WriteTo(ctx, &b); !errors.Is(err, failed) || calls != 1 || int64(b.Len()) >= plan.Size() || bytes.Contains(b.Bytes(), []byte(DigestMarkerPrefix)) {
			t.Fatal(err, calls, b.Len())
		}
		src.read = 0
		src.size++
		if _, _, err := p.CarrierDigest(); !errors.Is(err, ErrInvalidDigest) {
			t.Fatal(err)
		}
		if _, err := p.Plan(ctx); !errors.Is(err, ErrInvalidDigest) {
			t.Fatal(err)
		}
		if err := plan.WriteTo(ctx, io.Discard); !errors.Is(err, ErrInvalidDigest) {
			t.Fatal(err)
		}
		src.size--
	}
}

func TestPreparedDeclarationIsNotVerification(t *testing.T) {
	ctx := context.Background()
	body := []byte("fixed view")
	src := preparedDense(t, bytes.NewReader(body), uint64(len(body)))
	p, err := Prepare(ctx, "disk", src, 0)
	if err != nil {
		t.Fatal(err)
	}
	scheme, digest, err := p.CarrierDigest()
	if err != nil {
		t.Fatal(err)
	}
	plan, err := p.Plan(ctx)
	if err != nil {
		t.Fatal(err)
	}

	// Violate the input contract deliberately. The prepared writer keeps
	// its declaration. A verifying receiver must reject the changed body.
	body[0] ^= 1
	var buf bytes.Buffer
	if err := plan.WriteTo(ctx, &buf); err != nil {
		t.Fatal(err)
	}
	read, _, err := SourceFrom(readerOnly{bytes.NewReader(buf.Bytes())}, "disk", WithExpectedDigest(scheme, digest))
	if err == nil {
		_, err = read.ReadAt(ctx, make([]byte, len(body)), 0)
	}
	if !errors.Is(err, ErrDigestMismatch) {
		t.Fatalf("full validation: %v", err)
	}

	// Live and other ordinary writers must still measure the actual bytes,
	// even when given a source implementing IdentityProvider.
	declared, _ := p.TarStreamDigest("disk")
	check := WithIdentityCheck(func(got [32]byte) error {
		if got != declared {
			return ErrDigestMismatch
		}
		return nil
	})
	if _, _, err := WriteTo(ctx, io.Discard, "disk", p, check); !errors.Is(err, ErrDigestMismatch) {
		t.Fatal(err)
	}
}

func TestPreparedRebindingKeepsOriginalSizeGuard(t *testing.T) {
	ctx := t.Context()
	src := &commitSource{size: 4096, kind: sparse.Data}
	p, err := Prepare(ctx, "disk", src, 0)
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"image", "overlay"} {
		p, err = Prepare(ctx, name, p, 0)
		if err != nil {
			t.Fatal(err)
		}
	}
	plan, err := p.Plan(ctx)
	if err != nil {
		t.Fatal(err)
	}
	src.size++
	if _, _, err := p.CarrierDigest(); !errors.Is(err, ErrInvalidDigest) {
		t.Fatalf("derive a name from resized source: %v", err)
	}
	if _, err := p.Plan(ctx); !errors.Is(err, ErrInvalidDigest) {
		t.Fatalf("plan a resized source: %v", err)
	}
	if err := plan.WriteTo(ctx, io.Discard); !errors.Is(err, ErrInvalidDigest) {
		t.Fatalf("write a resized source: %v", err)
	}
	for _, invalid := range []*Prepared{p, {}} {
		if _, err := Prepare(ctx, "disk", invalid, 0); !errors.Is(err, ErrInvalidDigest) {
			t.Fatalf("rebind an invalid declaration: %v", err)
		}
	}
}

type cancelOnFirstRead struct {
	io.Reader
	cancel context.CancelFunc
}

func (r cancelOnFirstRead) Read(p []byte) (int, error) {
	r.cancel()
	return r.Reader.Read(p)
}

func TestSequentialCancellationOnOmittedZeros(t *testing.T) {
	src := &commitSource{kind: sparse.Zero, size: 256 << 10}
	var wire bytes.Buffer
	if _, _, err := WriteTo(t.Context(), &wire, "disk", src); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	_, _, err := SourceFromContext(ctx, cancelOnFirstRead{&wire, cancel}, "disk")
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("verification of all-Zero payload returned %v", err)
	}
}
