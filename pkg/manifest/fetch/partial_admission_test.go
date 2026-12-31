package fetch

import (
	"bytes"
	"context"
	"crypto/sha256"
	"math/rand"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/kuasar-sandbox/accelerator/pkg/cache"
	"github.com/kuasar-sandbox/accelerator/pkg/manifest/codec"
	mc "github.com/kuasar-sandbox/accelerator/pkg/manifest/crypto"
	"github.com/kuasar-sandbox/accelerator/pkg/store"
)

type rangeCounter struct {
	*countingChunkEncryptor
	ranges int
}

func (e *rangeCounter) DecryptChunkRangeTo(ctx context.Context, k [32]byte, b []byte, n, off int, d []byte) error {
	e.ranges++
	return e.inner.DecryptChunkRangeTo(ctx, k, b, n, off, d)
}

func TestPartialReadPressureAdmission(t *testing.T) {
	const size = 128 << 10
	ctx := context.Background()
	for _, compressed := range []bool{false, true} {
		enc := &rangeCounter{countingChunkEncryptor: &countingChunkEncryptor{inner: &mc.AESChunkEncryptor{}}}
		getter := &chunkMapGetter{chunks: map[store.ContentKey][]byte{}}
		m := &codec.Manifest{Version: codec.Version1, ImageSize: 3 * size}
		var keys [][32]byte
		plain := make([]byte, 3*size)
		for i := 0; i < 3; i++ {
			chunk := plain[i*size : (i+1)*size]
			if compressed {
				copy(chunk, bytes.Repeat([]byte{byte(i + 1)}, size))
			} else {
				rand.New(rand.NewSource(int64(i))).Read(chunk)
			}
			ct, h, k, err := enc.inner.EncryptChunk(ctx, [32]byte{1}, chunk)
			if err != nil {
				t.Fatal(err)
			}
			if (ct[0] == mc.ChunkFormatAESSnappy) != compressed {
				t.Fatal("unexpected compression")
			}
			getter.chunks[h] = ct
			keys = append(keys, k)
			m.Entries = append(m.Entries, codec.ChunkEntry{Offset: uint64(i * size), Size: size, CiphertextHash: h})
		}
		s := newManifestStream(m, keys, getter, getter, enc)
		s.chunkCache.maxEntries = 1
		read := func(off int) {
			t.Helper()
			p := make([]byte, 4096)
			if n, err := s.ReadAt(ctx, p, uint64(off)); err != nil || n != len(p) || !bytes.Equal(p, plain[off:off+len(p)]) {
				t.Fatalf("read %d: %d %v", off, n, err)
			}
		}
		read(3)
		read(71)
		read(size + 1)
		if !compressed && (enc.ranges != 1 || enc.decrypts.Load() != 1) {
			t.Fatal("cold miss should use a range")
		}
		if compressed && (enc.ranges != 0 || enc.decrypts.Load() != 2) {
			t.Fatal("compressed chunk should be retained")
		}
		read(size + 5)
		read(size + 42)
		if !compressed && (enc.ranges != 3 || enc.decrypts.Load() != 1 || s.chunkCache.bytes != size+1) {
			t.Fatal("repeat miss fetched or promoted RAW early")
		}
		if compressed && s.chunkCache.bytes != size {
			t.Fatal("unexpected compressed entry size")
		}
		for i := 0; i < promoteHits; i++ {
			read(size + 512 + i)
		}
		if enc.decrypts.Load() != 2 || getter.calls.Load() != 2 || s.chunkCache.bytes != size {
			t.Fatalf("promotion: %d decodes, %d loads, %d bytes", enc.decrypts.Load(), getter.calls.Load(), s.chunkCache.bytes)
		}
		for h, v := range getter.chunks {
			if sha256.Sum256(v) != h {
				t.Fatal("ciphertext changed")
			}
		}
		getter.chunks[m.Entries[2].CiphertextHash][8] ^= 1
		if _, err := s.ReadAt(ctx, make([]byte, 4096), 2*size+1); err == nil {
			t.Fatal("corruption accepted")
		}
		getter.chunks[m.Entries[2].CiphertextHash][8] ^= 1
		before := getter.calls.Load()
		read(2 * size)
		read(2*size + 4096)
		if n := getter.calls.Load() - before; n != 1 {
			t.Fatalf("sequential pages made %d Getter calls", n)
		}
		read(2*size - 1536)
		s.Close()
	}
}

// A retained handle may call back into its owner. Exercise release timing
// with an active reader and verify that the cache is not locked on release.
type observedRawBlob struct {
	cache.Blob
	releases  atomic.Int32
	onRelease func()
}

func (b *observedRawBlob) Release() {
	b.releases.Add(1)
	b.onRelease()
	b.Blob.Release()
}

func seedPartialCache(t *testing.T, d time.Duration) *decryptedChunkCache {
	t.Helper()
	c := newDecryptedChunkCache(1, 8192, d)
	t.Cleanup(c.close)
	l, err := c.acquireOrLoad(context.Background(), testDecryptedChunkKey(0), func(context.Context) ([]byte, error) { return make([]byte, 4096), nil })
	if err != nil {
		t.Fatal(err)
	}
	l.release()
	return c
}

func TestRetainedRawLifetime(t *testing.T) {
	for _, what := range []string{"evict", "close", "expire", "promote", "stale promotion", "close during load"} {
		t.Run(what, func(t *testing.T) {
			c := seedPartialCache(t, time.Hour)
			key := testDecryptedChunkKey(1)
			key.plaintextSize = 4096
			blob := &observedRawBlob{Blob: cache.NewMemBlob(make([]byte, 4097)), onRelease: func() {
				if !c.mu.TryLock() {
					t.Fatal("release under lock")
				}
				c.mu.Unlock()
			}}
			l, err := c.acquireChunk(context.Background(), key, func(_ context.Context, allow bool) ([]byte, cache.Blob, error) {
				if !allow {
					t.Fatal("expected RAW")
				}
				if what == "close during load" {
					c.close()
				}
				return nil, blob, nil
			})
			if err != nil {
				t.Fatal(err)
			}
			dst := bytes.Repeat([]byte{1}, 4096)
			switch what {
			case "evict":
				next, err := c.acquireOrLoad(context.Background(), testDecryptedChunkKey(3), func(context.Context) ([]byte, error) { return make([]byte, 4096), nil })
				if err != nil {
					t.Fatal(err)
				}
				next.release()
			case "close":
				c.close()
			case "expire":
				c.mu.Lock()
				c.expireLocked(time.Now().Add(2 * time.Hour))
				c.unlock()
			case "promote":
				c.promote(l.entry, dst)
				next := c.acquire(key)
				if next == nil || next.entry.raw != nil || !bytes.Equal(next.bytes(), dst) || c.bytes != 4096 {
					t.Fatal("missing plaintext")
				}
				// The old RAW lease and the new plaintext lease retire independently.
				plain := next.bytes()
				want := bytes.Clone(plain)
				c.close()
				if !bytes.Equal(next.bytes(), want) {
					t.Fatal("close cleared promoted plaintext while pinned")
				}
				next.release()
				if !allZero(plain) {
					t.Fatal("promoted plaintext retained after its final reader")
				}
			case "stale promotion":
				c.close()
				c.promote(l.entry, dst)
				if !allZero(dst) {
					t.Fatal("stale plaintext retained")
				}
			}
			if blob.releases.Load() != 0 || l.entry.raw != blob {
				t.Fatal("pinned Blob released")
			}
			l.release()
			c.close()
			if blob.releases.Load() != 1 || c.bytes != 0 || len(c.entries) != 0 || len(c.inflight) != 0 {
				t.Fatal("leaked handle or entry")
			}
		})
	}
}

func TestRawBoundaryAndReuse(t *testing.T) {
	c := seedPartialCache(t, time.Hour)
	c.mu.Lock()
	defer c.unlock()
	if c.preferRawLocked(8192) || !c.preferRawLocked(4096) {
		t.Fatal("format byte budget")
	}
	cold := c.lru.Back().Value.(*decryptedChunkEntry)
	cold.hits = promoteHits
	if c.preferRawLocked(4096) {
		t.Fatal("hot victim should retain eager policy")
	}
}

func TestRawConcurrentPromotion(t *testing.T) {
	ctx := context.Background()
	c := seedPartialCache(t, time.Hour)
	key := testDecryptedChunkKey(2)
	key.plaintextSize = 4096
	var loads, promotions atomic.Int32
	blob := &observedRawBlob{Blob: cache.NewMemBlob(make([]byte, 4097)), onRelease: func() {}}
	start, advance := make(chan struct{}), make(chan struct{})
	var group sync.WaitGroup
	for range 24 {
		group.Add(1)
		go func() {
			defer group.Done()
			l, err := c.acquireChunk(ctx, key, func(_ context.Context, raw bool) ([]byte, cache.Blob, error) {
				if !raw {
					t.Error("missing RAW permission")
				}
				if loads.Add(1) == 1 {
					close(start)
				}
				<-advance
				return nil, blob, nil
			})
			if err != nil {
				t.Error(err)
				return
			}
			defer l.release()
			if l.promote {
				promotions.Add(1)
				c.promote(l.entry, make([]byte, 4096))
			}
			if l.entry.raw != nil {
				if len(l.entry.raw.Bytes()) != 4097 || blob.releases.Load() != 0 {
					t.Error("released before last reader")
				}
			} else if len(l.bytes()) != 4096 {
				t.Error("lost promoted entry")
			}
		}()
	}
	<-start
	cancelCtx, cancel := context.WithCancel(ctx)
	cancel()
	_, err := c.acquireOrLoad(cancelCtx, key, func(context.Context) ([]byte, error) { t.Error("second loader"); return nil, context.Canceled })
	close(advance)
	group.Wait()
	if err != context.Canceled || loads.Load() != 1 || promotions.Load() != 1 || blob.releases.Load() != 1 {
		t.Fatalf("waiter=%v loads=%d promotions=%d releases=%d", err, loads.Load(), promotions.Load(), blob.releases.Load())
	}
}

func TestRawLoadFailureRetry(t *testing.T) {
	c := seedPartialCache(t, time.Hour)
	key := testDecryptedChunkKey(3)
	key.plaintextSize = 4096
	_, err := c.acquireChunk(context.Background(), key, func(_ context.Context, _ bool) ([]byte, cache.Blob, error) { return nil, nil, context.Canceled })
	if err != context.Canceled || c.acquire(key) != nil || len(c.inflight) > 0 {
		t.Fatal("failed load cached")
	}
	l, err := c.acquireChunk(context.Background(), key, func(_ context.Context, raw bool) ([]byte, cache.Blob, error) {
		if !raw {
			t.Fatal("expected RAW on retry")
		}
		return nil, cache.NewMemBlob(make([]byte, 4097)), nil
	})
	if err != nil {
		t.Fatal(err)
	}
	l.release()
	for round := 0; round < 2; round++ {
		for i := 0; i < promoteHits; i++ {
			next := c.acquire(key)
			if next.promote != (i == promoteHits-1) {
				t.Fatal("unexpected promotion threshold")
			}
			if next.promote {
				if round == 0 {
					c.promote(next.entry, nil)
				} else {
					c.promote(next.entry, make([]byte, 4096))
				}
			}
			next.release()
		}
	}
	if c.entries[key].raw != nil || c.bytes != 4096 {
		t.Fatal("failed promotion retry")
	}
}

type concurrentRangeCounter struct{ *countingChunkEncryptor }

func (r concurrentRangeCounter) DecryptChunkRangeTo(ctx context.Context, k [32]byte, b []byte, n, off int, dst []byte) error {
	return r.inner.DecryptChunkRangeTo(ctx, k, b, n, off, dst)
}

func TestConcurrentRawPageReads(t *testing.T) {
	ctx := context.Background()
	const size = 128 << 10
	dec := concurrentRangeCounter{&countingChunkEncryptor{inner: &mc.AESChunkEncryptor{}}}
	g := &chunkMapGetter{chunks: map[store.ContentKey][]byte{}}
	m := &codec.Manifest{Version: codec.Version1, ImageSize: 2 * size}
	var keys [][32]byte
	p := make([]byte, 2*size)
	rand.New(rand.NewSource(412)).Read(p)
	for i := 0; i < 2; i++ {
		ct, h, k, err := dec.inner.EncryptChunk(ctx, [32]byte{1}, p[i*size:(i+1)*size])
		if err != nil || ct[0] != mc.ChunkFormatAESRaw {
			t.Fatal("RAW fixture", err)
		}
		g.chunks[h] = ct
		keys = append(keys, k)
		m.Entries = append(m.Entries, codec.ChunkEntry{Offset: uint64(i * size), Size: size, CiphertextHash: h})
	}
	s := newManifestStream(m, keys, g, g, dec)
	defer s.Close()
	s.chunkCache.maxEntries = 1
	check := func(off, n int) {
		dst := make([]byte, n)
		got, err := s.ReadAt(ctx, dst, uint64(off))
		if err != nil || got != n || !bytes.Equal(dst, p[off:off+n]) {
			t.Errorf("read %d/%d failed: %d %v", off, n, got, err)
		}
	}
	check(0, 4096)
	check(size+1, 4096)
	check(size, size)
	var wg sync.WaitGroup
	for n := 0; n < 32; n++ {
		wg.Add(1)
		go func(i int) { defer wg.Done(); check(size+i*4096, 4096) }(n)
	}
	wg.Wait()
	if g.calls.Load() != 2 || dec.decrypts.Load() != 2 {
		t.Fatalf("got %d loads, %d full decodes", g.calls.Load(), dec.decrypts.Load())
	}
}
