package tarstream

import (
	"context"
	"fmt"
	"hash"

	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
)

// LogicalDigest computes the same plaintext identity as a tarstream while a
// different carrier consumes the logical data. Construction reads layout only;
// Observe consumes the caller's already-read bytes and never reads Source data.
// Callers serialize observations in increasing, nonoverlapping logical order.
// Hole/Zero gaps are synthesized from authoritative metadata. Skipping Data,
// overlapping observations, and incomplete Data consumption fail explicitly.
type LogicalDigest struct {
	source                    sparse.Source
	name                      string
	size, payloadSize, offset uint64
	payload, tail             hash.Hash
	err                       error
}

func NewLogicalDigest(ctx context.Context, name string, source sparse.Source, payloadSize uint64) (*LogicalDigest, error) {
	name = normalizeName(name)
	if source == nil || name == "" || source.Size() > 1<<62 || payloadSize > source.Size() || payloadSize > maxPresencePayload || source.Size()-payloadSize > maxMetadataTailSize {
		return nil, ErrInvalidDigest
	}
	// Logical presence has the ordinary writer's bitmap capacity. The stored
	// sparse-map extent limit does not apply to omitted Zero/Hole intervals.
	presence := make([]byte, (presencePages(payloadSize)+7)/8)
	for offset := uint64(0); offset < source.Size(); {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		run, err := source.RunAt(offset, source.Size()-offset)
		if err != nil {
			return nil, err
		}
		if run == nil || run.Offset() != offset || run.End() <= offset || run.End() > source.Size() || run.Kind() > sparse.Data {
			return nil, ErrInvalidDigest
		}
		end := run.End()
		if run.Kind() == sparse.Hole && end > payloadSize {
			return nil, fmt.Errorf("%w: metadata tail contains a hole", ErrInvalidDigest)
		}
		if offset < payloadSize {
			clipped := min(end, payloadSize)
			if run.Kind() == sparse.Hole {
				if offset%presencePage != 0 || (clipped != payloadSize && clipped%presencePage != 0) {
					return nil, fmt.Errorf("%w: unaligned presence hole", ErrInvalidDigest)
				}
			} else {
				setPresenceRange(presence, offset/presencePage, presencePages(clipped))
			}
		}
		offset = end
	}
	payload, _ := presencePayloadHasher(payloadSize, presence)
	return &LogicalDigest{source: source, name: name, size: source.Size(), payloadSize: payloadSize, payload: payload, tail: newTailHasher(source.Size() - payloadSize)}, nil
}

// Observe accounts for bytes from one successful normal receive read. It does
// not inspect or rescan another carrier and does not take ownership of data.
func (d *LogicalDigest) Observe(offset uint64, data []byte) error {
	if d.err != nil {
		return d.err
	}
	if offset < d.offset || offset > d.size || uint64(len(data)) > d.size-offset {
		d.err = fmt.Errorf("%w: unordered or out-of-range observation", ErrInvalidDigest)
		return d.err
	}
	if err := d.consume(offset, nil); err != nil {
		d.err = err
		return err
	}
	d.err = d.consume(offset+uint64(len(data)), data)
	return d.err
}

func (d *LogicalDigest) consume(end uint64, data []byte) error {
	for d.offset < end {
		run, err := d.source.RunAt(d.offset, end-d.offset)
		if err != nil {
			return err
		}
		if run == nil || run.Offset() != d.offset || run.End() <= d.offset || run.End() > end || run.Kind() > sparse.Data {
			return ErrInvalidDigest
		}
		n := run.End() - d.offset
		switch run.Kind() {
		case sparse.Hole:
			if run.End() > d.payloadSize {
				return ErrInvalidDigest
			}
			d.offset += n
		case sparse.Zero:
			for left := n; left > 0; {
				count := min(left, uint64(len(identityZeros)))
				d.write(identityZeros[:count])
				left -= count
			}
		case sparse.Data:
			if data == nil {
				return fmt.Errorf("%w: unconsumed Data at %d", ErrInvalidDigest, d.offset)
			}
			d.write(data[:n])
		}
		if data != nil {
			data = data[n:]
		}
	}
	return nil
}

func (d *LogicalDigest) write(data []byte) {
	if d.offset < d.payloadSize {
		n := min(uint64(len(data)), d.payloadSize-d.offset)
		_, _ = d.payload.Write(data[:n])
		d.offset += n
		data = data[n:]
	}
	if len(data) > 0 {
		_, _ = d.tail.Write(data)
		d.offset += uint64(len(data))
	}
}

// Sum completes only metadata-defined Hole/Zero suffixes. An unread Data
// suffix is an error, not a request to download or verify the source again.
func (d *LogicalDigest) Sum() ([32]byte, error) {
	if d.err != nil {
		return [32]byte{}, d.err
	}
	if err := d.consume(d.size, nil); err != nil {
		d.err = err
		return [32]byte{}, err
	}
	var payload, tail [32]byte
	copy(payload[:], d.payload.Sum(nil))
	copy(tail[:], d.tail.Sum(nil))
	return composeDigest(d.name, d.size, d.payloadSize, payload, tail), nil
}
