package fetch

import (
	"bytes"
	"context"
	"crypto/sha256"
	"github.com/kuasar-sandbox/accelerator/pkg/manifest/codec"
	mc "github.com/kuasar-sandbox/accelerator/pkg/manifest/crypto"
	"github.com/kuasar-sandbox/accelerator/pkg/store"
	"math/rand"
	"testing"
	"time"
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
		if enc.decrypts.Load() != 2 || getter.calls.Load() != int64(2+enc.ranges) {
			t.Fatalf("unexpected promotion %d %d", enc.decrypts.Load(), getter.calls.Load())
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

// A waiter arriving during range decode must receive the full result.
func TestConcurrentPartialPromotion(t *testing.T) {
	c := newDecryptedChunkCache(1, 4096, time.Hour)
	defer c.close()
	seed, err := c.acquireOrLoad(context.Background(), testDecryptedChunkKey(0), func(context.Context) ([]byte, error) { return make([]byte, 4096), nil })
	if err != nil {
		t.Fatal(err)
	}
	seed.release()
	key := testDecryptedChunkKey(1)
	started, release := make(chan struct{}), make(chan struct{})
	result := make(chan *decryptedChunkLease, 2)
	go func() {
		lease, err := c.acquirePartial(context.Background(), key, true, func(_ context.Context, probe bool) ([]byte, error) {
			if probe {
				close(started)
				<-release
				return nil, nil
			}
			return bytes.Repeat([]byte{0x62}, 4096), nil
		})
		if err != nil {
			t.Error(err)
		}
		result <- lease
	}()
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("no probe")
	}
	go func() {
		lease, err := c.acquireOrLoad(context.Background(), key, func(context.Context) ([]byte, error) { t.Error("unexpected second load"); return nil, context.Canceled })
		if err != nil {
			t.Error(err)
		}
		result <- lease
	}()
	deadline := time.Now().Add(3 * time.Second)
	for {
		c.mu.Lock()
		pending := c.inflight[key]
		joined := pending != nil && pending.shared
		c.mu.Unlock()
		if joined {
			break
		}
		if time.Now().After(deadline) {
			close(release)
			t.Fatal("no waiter")
		}
		time.Sleep(time.Millisecond)
	}
	close(release)
	for range 2 {
		select {
		case l := <-result:
			if l == nil || len(l.bytes()) != 4096 || l.bytes()[7] != 0x62 {
				t.Fatal("invalid promoted lease")
			}
			l.release()
		case <-time.After(3 * time.Second):
			t.Fatal("waiter blocked")
		}
	}
}

func TestPartialAdmissionRetryAndClose(t *testing.T) {
	c := newDecryptedChunkCache(1, 4096, time.Hour)
	defer c.close()
	ctx := context.Background()
	seed, err := c.acquireOrLoad(ctx, testDecryptedChunkKey(0), func(context.Context) ([]byte, error) { return make([]byte, 4096), nil })
	if err != nil {
		t.Fatal(err)
	}
	seed.release()
	key := testDecryptedChunkKey(1)
	canceled, cancel := context.WithCancel(ctx)
	defer cancel()
	_, err = c.acquirePartial(canceled, key, true, func(ctx context.Context, probe bool) ([]byte, error) {
		if !probe {
			t.Fatal("expected range attempt")
		}
		cancel()
		return nil, ctx.Err()
	})
	if err != context.Canceled {
		t.Fatalf("canceled probe: %v", err)
	}
	if len(c.inflight) != 0 || len(c.recent) != 0 {
		t.Fatal("failed probe was retained")
	}
	l, err := c.acquirePartial(ctx, key, true, func(_ context.Context, probe bool) ([]byte, error) {
		if !probe {
			t.Fatal("retry should still use a range")
		}
		c.close()
		return nil, nil
	})
	if err != nil || l != nil || len(c.inflight) != 0 || len(c.recent) != 0 || c.bytes != 0 {
		t.Fatal("closed cache retained state")
	}
	if _, err = c.acquireOrLoad(ctx, key, func(context.Context) ([]byte, error) { t.Fatal("load after close"); return nil, nil }); err != errManifestChunkCacheClosed {
		t.Fatalf("closed: %v", err)
	}
}
