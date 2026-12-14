//go:build !no_rocksdb

package rocks

import (
	"bytes"
	"strconv"
	"testing"

	"github.com/kuasar-sandbox/accelerator/pkg/cache/rocks/internal/native"
)

func TestBlobCacheReusesSharedBudget(t *testing.T) {
	for _, direct := range []bool{false, true} {
		t.Run("direct_reads="+strconv.FormatBool(direct), func(t *testing.T) {
			cfg := tempRocksConfigT(t)
			cfg.DirectReads = &direct
			nativeCfg := buildConfig(cfg)
			nativeCfg.TrackBlobIO = true
			db, err := native.Open(cfg.Path, nativeCfg, false, nil)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				if db != nil {
					if err := db.Close(); err != nil {
						t.Error(err)
					}
				}
			})
			cfs := []int{native.Chunk, native.Manifest, native.Blob}
			key := []byte("same key, separate column families")
			for _, cf := range cfs {
				value := bytes.Repeat([]byte{byte(cf)}, 128<<10)
				if err := db.Put(cf, key, value); err != nil {
					t.Fatal(err)
				}
				if err := db.Flush(cf); err != nil {
					t.Fatal(err)
				}
			}

			for _, phase := range []string{"after-flush", "reopen-read-only"} {
				if phase == "reopen-read-only" {
					err := db.Close()
					db = nil
					if err != nil {
						t.Fatal(err)
					}
					db, err = native.Open(cfg.Path, nativeCfg, true, nil)
					if err != nil {
						t.Fatal(err)
					}
				}
				for _, cf := range cfs {
					want := bytes.Repeat([]byte{byte(cf)}, 128<<10)
					read := func() {
						t.Helper()
						var got []byte
						found, err := db.Read(cf, key, func(n int) []byte {
							got = make([]byte, n)
							return got
						})
						if err != nil || !found || !bytes.Equal(got, want) {
							t.Fatalf("%s cf=%d: found=%v err=%v, value matches=%v", phase, cf, found, err, bytes.Equal(got, want))
						}
					}
					before := db.BlobReadBytes()
					read()
					cold := db.BlobReadBytes()
					if cold <= before {
						t.Fatalf("%s cf=%d: first read did not fetch a flushed blob", phase, cf)
					}
					for i := 0; i < 8; i++ {
						read()
					}
					if delta := db.BlobReadBytes() - cold; delta != 0 {
						t.Fatalf("%s cf=%d: hot reads fetched %d blob-file bytes", phase, cf, delta)
					}
					blockUsage := db.Property(cf, "rocksdb.block-cache-usage")
					blobUsage := db.Property(cf, "rocksdb.blob-cache-usage")
					usage, err := strconv.ParseUint(blobUsage, 10, 64)
					if err != nil || usage < uint64(len(want)) || blockUsage != blobUsage {
						t.Fatalf("%s cf=%d: caches do not share payload usage: block=%q blob=%q", phase, cf, blockUsage, blobUsage)
					}
					for _, property := range []string{"rocksdb.block-cache-capacity", "rocksdb.blob-cache-capacity"} {
						if got := db.Property(cf, property); got != strconv.FormatUint(nativeCfg.CacheBytes, 10) {
							t.Fatalf("%s cf=%d: %s=%q, want %d", phase, cf, property, got, nativeCfg.CacheBytes)
						}
					}
					t.Logf("%s cf=%d: cold blob read=%d bytes; 8 hot reads=0 blob-file bytes", phase, cf, cold-before)
				}
			}
		})
	}
}
