package tarstream

import (
	"context"
	"fmt"
	"io"
	"strings"

	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
)

// Prepared binds a canonical plaintext identity to one immutable logical view.
// The owner must keep the exact, repeatable view pinned until every write has
// finished. A declaration from a carrier must already be trusted by the caller.
type Prepared struct {
	src  sparse.Source
	name string
	size uint64
	id   carrierIdentity
}

// Prepare is for content providers. A complete declaration needs no reads.
// With only a payload commitment it reads the dense tail. Otherwise it measures
// the logical view once without encoding a carrier. indexMemory limits temporary
// measurement indexes as in WithIndexMemoryLimit (zero selects the default).
// No extent index is retained between preparation and a requested write.
func Prepare(ctx context.Context, name string, src sparse.Source, indexMemory uint64) (*Prepared, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	name = normalizeName(name)
	if nilInterface(src) || name == "" || name == presenceName || strings.HasPrefix(name, DigestMarkerPrefix) {
		return nil, ErrInvalidDigest
	}
	p := &Prepared{src: src, name: name, size: src.Size()}
	if previous, ok := src.(*Prepared); ok {
		// Keep the original source's size guard across entry-name changes.
		if previous.src == nil || previous.src.Size() != p.size {
			return nil, ErrInvalidDigest
		}
		p.src = previous.src
	}
	p.id.payloadSize = p.size
	var known, committed bool
	if provider, ok := src.(IdentityProvider); ok {
		p.id.payloadSize, p.id.payload, committed = provider.PayloadCommitment()
		p.id.digest, known = provider.TarStreamDigest(name)
	}
	boundary := p.id.payloadSize
	// A verified legacy carrier can exceed the current presence writer limit.
	// Keep it eligible for reuse. Plan still checks whether it can be written.
	if boundary > p.size || p.size-boundary > maxMetadataTailSize || (boundary > maxPresencePayload && !(committed && known)) {
		return nil, ErrInvalidDigest
	}
	switch {
	case !committed:
		plan, err := makeWritePlanLimited(ctx, name, p, indexMemory)
		if err != nil {
			return nil, err
		}
		acc := plan.accumulator(ctx)
		if err := plan.copyPayload(ctx, acc, src, nil); err != nil {
			return nil, err
		}
		measured, err := acc.finish(name, p.size, boundary)
		if err != nil {
			return nil, err
		}
		if known && measured.digest != p.id.digest {
			return nil, ErrDigestMismatch
		}
		p.id = measured
	case !known:
		tailSize := p.size - boundary
		if indexMemory != 0 && tailSize > indexMemory {
			return nil, fmt.Errorf("tarstream: writer index memory limit exceeded")
		}
		tail := make([]byte, tailSize)
		if len(tail) > 0 {
			n, err := src.ReadAt(ctx, tail, boundary)
			if err != nil {
				return nil, err
			}
			if n != len(tail) {
				return nil, io.ErrUnexpectedEOF
			}
		}
		digest, err := ComposeDigest(name, p.size, boundary, p.id.payload, tail)
		if err != nil {
			return nil, err
		}
		p.id.digest = digest
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if p.src.Size() != p.size {
		return nil, ErrInvalidDigest
	}
	return p, nil
}

// RunAt forwards metadata queries to the same borrowed view.
func (p *Prepared) RunAt(offset, limit uint64) (sparse.Run, error) {
	return p.src.RunAt(offset, limit)
}

// ReadAt forwards reads without exposing ownership of the underlying pin.
func (p *Prepared) ReadAt(ctx context.Context, buf []byte, offset uint64) (int, error) {
	return p.src.ReadAt(ctx, buf, offset)
}

// Name is the normalized entry name.
func (p *Prepared) Name() string { return p.name }

// Size is the total logical size including the dense tail.
func (p *Prepared) Size() uint64 { return p.size }

// TarStreamDigest returns the plaintext digest only for the prepared name.
func (p *Prepared) TarStreamDigest(name string) ([32]byte, bool) {
	if p == nil || p.src == nil || normalizeName(name) != p.name {
		return [32]byte{}, false
	}
	return p.id.digest, true
}

// PayloadCommitment returns the prepared payload boundary and commitment.
func (p *Prepared) PayloadCommitment() (uint64, [32]byte, bool) {
	if p == nil || p.src == nil {
		return 0, [32]byte{}, false
	}
	return p.id.payloadSize, p.id.payload, true
}

// CarrierDigest derives the external identity without reading the view.
// Use the same codec when planning the write.
func (p *Prepared) CarrierDigest(options ...WriteOption) (string, string, error) {
	if p == nil || p.src == nil || p.src.Size() != p.size {
		return "", "", ErrInvalidDigest
	}
	return CarrierDigest(p.name, p, options...)
}

// PreparedWrite binds one encoder layout, codec and declaration to its source.
type PreparedWrite struct {
	src sparse.Source
	id  carrierIdentity
	out outputPlan
}

// Plan builds the physical layout from metadata only. WithIdentityCheck
// requires the ordinary WriteTo, which measures the actual source bytes.
func (p *Prepared) Plan(ctx context.Context, options ...WriteOption) (*PreparedWrite, error) {
	if p == nil || p.src == nil || p.src.Size() != p.size {
		return nil, ErrInvalidDigest
	}
	opts, err := parseWriteOptions(options)
	if err != nil {
		return nil, err
	}
	if opts.identityCheck != nil {
		return nil, fmt.Errorf("%w: WithIdentityCheck requires WriteTo", ErrInvalidOption)
	}
	plan, err := makeWritePlanLimited(ctx, p.name, p, opts.indexMemory)
	if err != nil {
		return nil, err
	}
	out, err := plan.output(opts)
	if err != nil {
		return nil, err
	}
	return &PreparedWrite{src: p.src, id: p.id, out: out}, nil
}

// Size returns the exact physical byte count including encrypted framing.
func (w *PreparedWrite) Size() int64 { return w.out.size }

// WriteTo emits the pinned view with its declared marker. No payload digest is
// calculated. Success alone does not verify the source or commit the destination.
func (w *PreparedWrite) WriteTo(ctx context.Context, dst io.Writer) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if w == nil || w.src == nil || w.src.Size() != uint64(w.out.plan.logical) {
		return ErrInvalidDigest
	}
	_, err := w.out.write(ctx, dst, w.src, &w.id)
	return err
}
