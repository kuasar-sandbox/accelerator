package ingest

import (
	"bytes"
	"errors"
	"io"
	"testing"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest/chunker"
	"github.com/kuasar-sandbox/accelerator/pkg/manifest/fetch"
	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
)

type cdcTestStream struct{ sparse.Source }

func (cdcTestStream) Close() error { return nil }

func cdcLayer(t *testing.T, data []byte, holes []sparse.Extent) fetch.Stream {
	t.Helper()
	src, err := sparse.NewSource(bytes.NewReader(data), uint64(len(data)), holes)
	if err != nil {
		t.Fatal(err)
	}
	return cdcTestStream{src}
}

func TestIngest_CDCSourceIndependence(t *testing.T) {
	const page = chunker.PageSize
	// Alternate upper-layer Data and Hole pages over a dense base. The
	// composed image has adjacent Data runs served by different layers.
	base := bytes.Repeat([]byte{0x11}, 2<<20)
	upper := bytes.Repeat([]byte{0x22}, len(base))
	flat := bytes.Clone(base)
	var holes []sparse.Extent
	for off := 0; off < len(base); off += 2 * page {
		clear(upper[off+page : off+2*page])
		copy(flat[off:off+page], upper[off:off+page])
		holes = append(holes, sparse.Extent{Offset: uint64(off + page), Size: page})
	}

	for _, tc := range []struct {
		name string
		cdc  chunker.CDCConfig
	}{
		{name: "default"},
		{name: "32KiB", cdc: chunker.CDCConfig{Min: "8KiB", Avg: "32KiB", Max: "64KiB"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ch, err := chunker.New(chunker.Config{Mode: "cdc", CDC: tc.cdc})
			if err != nil {
				t.Fatal(err)
			}
			encode := func(src sparse.Source) *recordingStore {
				t.Helper()
				rec := &recordingStore{}
				ing := NewIngester(testKeyFn, nil, rec, ch, testEncryptor())
				if _, err := ing.Ingest(t.Context(), src, IngestOption{}); err != nil {
					t.Fatal(err)
				}
				return rec
			}
			layered := fetch.NewLayered(cdcLayer(t, upper, holes), cdcLayer(t, base, nil))
			defer layered.Close()
			got := encode(layered)
			want := encode(sparse.Dense(bytes.NewReader(flat), uint64(len(flat))))
			if got.manifestKey != want.manifestKey {
				t.Errorf("layered image has %d chunks, dense image has %d, manifest keys differ",
					len(loadManifest(t, got).Entries), len(loadManifest(t, want).Entries))
			}

			// A hole in both layers must still delimit two CDC segments.
			gap := holes[len(holes)/2]
			sparseBase := bytes.Clone(base)
			sparseFlat := bytes.Clone(flat)
			clear(sparseBase[gap.Offset : gap.Offset+gap.Size])
			clear(sparseFlat[gap.Offset : gap.Offset+gap.Size])
			layeredGap := fetch.NewLayered(cdcLayer(t, upper, holes), cdcLayer(t, sparseBase, []sparse.Extent{gap}))
			defer layeredGap.Close()
			got = encode(layeredGap)
			want = encode(cdcLayer(t, sparseFlat, []sparse.Extent{gap}))
			m := loadManifest(t, got)
			if len(m.Holes) != 1 || m.Holes[0] != gap {
				t.Errorf("holes = %v, want [%v]", m.Holes, gap)
			}
			if got.manifestKey != want.manifestKey {
				t.Error("layered and flat sparse images produced different manifest keys")
			}

			zero := &zeroRunIngestSource{data: flat[:page]}
			literal := make([]byte, zero.Size())
			copy(literal, zero.data)
			if encode(zero).manifestKey != encode(sparse.Dense(bytes.NewReader(literal), zero.Size())).manifestKey {
				t.Error("explicit Zero and literal zero bytes produced different manifest keys")
			}
		})
	}
}

func TestIngest_CDCTruncatedInput(t *testing.T) {
	ch, err := chunker.New(chunker.Config{})
	if err != nil {
		t.Fatal(err)
	}
	rec := &recordingStore{}
	ing := NewIngester(testKeyFn, nil, rec, ch, testEncryptor())
	src := sparse.Dense(bytes.NewReader([]byte("short")), 4096)
	_, err = ing.Ingest(t.Context(), src, IngestOption{})
	if !errors.Is(err, io.ErrUnexpectedEOF) || rec.manifest != nil {
		t.Fatalf("truncated input: err = %v, manifest published = %t", err, rec.manifest != nil)
	}
}
