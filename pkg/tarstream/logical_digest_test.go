package tarstream

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"io"
	"testing"

	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
)

func TestLogicalDigestMatchesCarrierFromOneReceivePass(t *testing.T) {
	ctx := context.Background()
	source, _ := presenceFixture(t)
	_, expected, err := WriteTo(ctx, io.Discard, "disk", source)
	if err != nil {
		t.Fatal(err)
	}
	digest, err := NewLogicalDigest(ctx, "disk", source, source.payload)
	if err != nil {
		t.Fatal(err)
	}
	var bytesRead uint64
	for offset := uint64(0); offset < source.Size(); {
		run, err := source.RunAt(offset, 127)
		if err != nil {
			t.Fatal(err)
		}
		if run.Kind() == sparse.Data {
			b := make([]byte, run.End()-offset)
			if n, err := run.ReadAt(ctx, b, 0); err != nil || n != len(b) {
				t.Fatalf("receive %d %v", n, err)
			}
			bytesRead += uint64(len(b))
			if err := digest.Observe(offset, b); err != nil {
				t.Fatal(err)
			}
		}
		offset = run.End()
	}
	got, err := digest.Sum()
	if err != nil || hex.EncodeToString(got[:]) != expected {
		t.Fatalf("digest %x want %s: %v", got, expected, err)
	}
	if bytesRead != 8192+source.Size()-source.payload {
		t.Fatalf("unexpected reads %d", bytesRead)
	}
	if again, err := digest.Sum(); err != nil || again != got {
		t.Fatal("Sum repeated input work")
	}
}

func TestLogicalDigestSupportsWriterPresenceCapacity(t *testing.T) {
	for _, tc := range []struct {
		name        string
		payload     uint64
		alternating bool
	}{
		{"more-than-stored-extent-limit", uint64(maxSparseExtents+1) * 2 * presencePage, true},
		{"one-tib", maxPresencePayload, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// These logical capacities need only a presence bitmap: there is no
			// stored payload. Compare the writer's layout commitment without
			// allocating, reading, or hashing the multi-GiB logical payload.
			source := &presencePlanSource{size: tc.payload + 17, payload: tc.payload, kind: sparse.Hole, alternating: tc.alternating}
			plan, err := makeWritePlan("disk", source)
			if err != nil {
				t.Fatal(err)
			}
			digest, err := NewLogicalDigest(context.Background(), "disk", source, source.payload)
			if err != nil {
				t.Fatal(err)
			}
			want, _ := presencePayloadHasher(source.payload, plan.presence)
			if !bytes.Equal(digest.payload.Sum(nil), want.Sum(nil)) {
				t.Fatal("logical layout commitment differs from ordinary writer")
			}
			if source.reads != 0 || plan.packedSize != 17 {
				t.Fatalf("unexpected payload work: reads=%d packed=%d", source.reads, plan.packedSize)
			}
		})
	}
}

func TestLogicalDigestRejectsUnrepresentablePresence(t *testing.T) {
	for _, source := range []*presencePlanSource{
		{size: maxPresencePayload + 1, payload: maxPresencePayload + 1, kind: sparse.Hole},
		{size: 8192, payload: 8192, holes: []sparse.Extent{{Offset: 1, Size: 4095}}},
		{size: 8192, payload: 8192, holes: []sparse.Extent{{Size: 4095}}},
	} {
		if _, err := makeWritePlan("disk", source); err == nil {
			t.Fatal("invalid fixture accepted by ordinary writer")
		}
		source.runs = 0
		if _, err := NewLogicalDigest(context.Background(), "disk", source, source.payload); !errors.Is(err, ErrInvalidDigest) {
			t.Fatalf("unrepresentable presence accepted: %v", err)
		}
		if source.reads != 0 || (source.payload > maxPresencePayload && source.runs != 0) {
			t.Fatal("invalid presence read content or traversed oversized layout")
		}
	}
}

func TestLogicalDigestNeverReadsDataToRepairMissingObservations(t *testing.T) {
	ctx := context.Background()
	for _, kind := range []sparse.RunKind{sparse.Hole, sparse.Zero, sparse.Data} {
		source := &commitSource{size: 4096, kind: kind}
		digest, err := NewLogicalDigest(ctx, "image", source, 4096)
		if err != nil {
			t.Fatal(err)
		}
		_, err = digest.Sum()
		if (err != nil) != (kind == sparse.Data) {
			t.Fatalf("kind %d: %v", kind, err)
		}
		if source.read != 0 {
			t.Fatal("digest read source content")
		}
	}
	for _, overlap := range []bool{false, true} {
		source := &commitSource{size: 4096, kind: sparse.Data}
		digest, err := NewLogicalDigest(ctx, "image", source, 4096)
		if err != nil {
			t.Fatal(err)
		}
		if overlap {
			if err := digest.Observe(0, []byte("first")); err != nil {
				t.Fatal(err)
			}
		}
		if err := digest.Observe(1, []byte("data")); err == nil {
			t.Fatal("accepted missing/overlapping Data")
		}
		if source.read != 0 {
			t.Fatal("digest repaired evidence with a data read")
		}
	}
}

func TestIdentityCheckUsesNormalWriterDigestBeforeCommit(t *testing.T) {
	for _, kind := range []sparse.RunKind{sparse.Hole, sparse.Zero, sparse.Data} {
		for _, fail := range []bool{false, true} {
			source := &commitSource{size: 4096, kind: kind}
			var output bytes.Buffer
			calls := 0
			var checked [32]byte
			sentinel := errors.New("input identity mismatch")
			_, digest, err := WriteTo(context.Background(), &output, "image", source, WithIdentityCheck(func(d [32]byte) error {
				calls++
				checked = d
				if fail {
					return sentinel
				}
				return nil
			}))
			if calls != 1 || (fail && !errors.Is(err, sentinel)) || (!fail && err != nil) {
				t.Fatalf("calls=%d fail=%v err=%v", calls, fail, err)
			}
			wantRead := uint64(0)
			if kind == sparse.Data {
				wantRead = 4096
			}
			if source.read != wantRead {
				t.Fatalf("extra source traversal: %d", source.read)
			}
			if !fail && hex.EncodeToString(checked[:]) != digest {
				t.Fatalf("checked %x, encoded %s", checked, digest)
			}
			if fail && bytes.Contains(output.Bytes(), []byte(DigestMarkerPrefix)) {
				t.Fatal("failed check committed a digest marker")
			}
		}
	}
	if _, _, err := WriteTo(context.Background(), io.Discard, "image", &commitSource{}, WithIdentityCheck(nil)); !errors.Is(err, ErrInvalidOption) {
		t.Fatal(err)
	}
}
