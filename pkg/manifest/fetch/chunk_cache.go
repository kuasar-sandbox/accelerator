package fetch

import (
	"container/list"
	"context"
	"errors"
	"sync"
	"time"

	"github.com/kuasar-sandbox/accelerator/pkg/cache"
	"github.com/kuasar-sandbox/accelerator/pkg/readerr"
)

const (
	manifestChunkCacheMaxEntries = 32
	manifestChunkCacheMaxBytes   = 32 << 20
	manifestChunkCacheIdleTTL    = 5 * time.Second
)

var errManifestChunkCacheClosed = readerr.Mark(errors.New("fetch: manifest chunk cache is closed"), false)

// decryptedChunkKey includes every input that determines plaintext. A single
// manifest stream can therefore reuse duplicate physical chunks without
// aliasing entries that happen to carry a different key or logical size.
type decryptedChunkKey struct {
	ciphertextHash [32]byte
	decryptKey     [32]byte
	plaintextSize  uint32
}

// Each entry holds either plaintext or a pinned, immutable RAW object.
// Its representation is immutable while any reader holds a lease.
type decryptedChunkEntry struct {
	raw      cache.Blob
	hits     uint8 // saturates at the promotion threshold, protected by cache.mu
	key      decryptedChunkKey
	plain    []byte
	lastUsed time.Time
	element  *list.Element
	readers  int
}

func (e *decryptedChunkEntry) size() int {
	if e.raw != nil {
		return int(e.key.plaintextSize) + 1 // RAW format byte and uncompressed payload
	}
	return len(e.plain)
}

type decryptedChunkLoad struct {
	done chan struct{}
}

// decryptedChunkCache is a per-manifestStream read cache. The resident
// entries are ordered most-recently-used first. Entries removed while a reader
// is copying from them are retired immediately and cleared after the last
// reader releases its lease.
type decryptedChunkCache struct {
	mu      sync.Mutex
	retired []cache.Blob // detached under mu, released after unlocking

	entries  map[decryptedChunkKey]*decryptedChunkEntry
	inflight map[decryptedChunkKey]*decryptedChunkLoad
	lru      list.List
	bytes    int

	maxEntries int
	maxBytes   int
	idleTTL    time.Duration
	timer      *time.Timer
	closed     bool
}

// Release can call back into the storage backend. Do not hold mu across it.
func (c *decryptedChunkCache) unlock() {
	retired := c.retired
	c.retired = nil
	c.mu.Unlock()
	for _, b := range retired {
		b.Release()
	}
}

func newDecryptedChunkCache(maxEntries, maxBytes int, idleTTL time.Duration) *decryptedChunkCache {
	return &decryptedChunkCache{
		entries:    make(map[decryptedChunkKey]*decryptedChunkEntry),
		inflight:   make(map[decryptedChunkKey]*decryptedChunkLoad),
		maxEntries: maxEntries,
		maxBytes:   maxBytes,
		idleTTL:    idleTTL,
	}
}

const promoteHits = 4

type decryptedChunkLease struct {
	promote bool
	cache   *decryptedChunkCache
	entry   *decryptedChunkEntry
}

func (l *decryptedChunkLease) bytes() []byte { return l.entry.plain }

func (l *decryptedChunkLease) release() {
	if l.entry != nil {
		l.cache.releaseEntry(l.entry)
		l.entry = nil
	}
}

// Count reuse while holding the existing LRU lock. Only the reader that
// reaches the threshold may convert the retained RAW object to plaintext.
func (c *decryptedChunkCache) pinLocked(entry *decryptedChunkEntry, now time.Time) *decryptedChunkLease {
	c.touchLocked(entry, now)
	entry.readers++
	l := &decryptedChunkLease{cache: c, entry: entry}
	if entry.hits < promoteHits {
		entry.hits++
		l.promote = entry.raw != nil && entry.hits == promoteHits
	}
	return l
}

func (c *decryptedChunkCache) acquire(key decryptedChunkKey) *decryptedChunkLease {
	now := time.Now()
	c.mu.Lock()
	defer c.unlock()
	if c.closed {
		return nil
	}
	c.expireLocked(now)
	entry := c.entries[key]
	if entry == nil {
		return nil
	}
	return c.pinLocked(entry, now)
}

// acquireOrLoad returns a pinned cache entry. Only one caller loads a missing
// key at a time; waiters with a live context retry after a failed load instead
// of inheriting another caller's cancellation or transient failure.
func (c *decryptedChunkCache) acquireOrLoad(
	ctx context.Context,
	key decryptedChunkKey,
	loader func(context.Context) ([]byte, error),
) (*decryptedChunkLease, error) {
	return c.acquireChunk(ctx, key, func(ctx context.Context, _ bool) ([]byte, cache.Blob, error) {
		p, err := loader(ctx)
		return p, nil, err
	})
}

// A successful load transfers either the plaintext or one RAW Blob handle.
// A loader that returns a Blob has already served its caller's range.
func (c *decryptedChunkCache) acquireChunk(ctx context.Context, key decryptedChunkKey,
	loader func(context.Context, bool) ([]byte, cache.Blob, error)) (*decryptedChunkLease, error) {
	for {
		now := time.Now()
		c.mu.Lock()
		if c.closed {
			c.unlock()
			return nil, errManifestChunkCacheClosed
		}
		c.expireLocked(now)
		if entry := c.entries[key]; entry != nil {
			l := c.pinLocked(entry, now)
			c.unlock()
			return l, nil
		}
		if load := c.inflight[key]; load != nil {
			done := load.done
			c.unlock()
			select {
			case <-done:
				continue
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}

		load := &decryptedChunkLoad{done: make(chan struct{})}
		c.inflight[key] = load
		allowRaw := c.preferRawLocked(int(key.plaintextSize))
		c.unlock()

		plain, raw, err := loader(ctx, allowRaw)
		c.mu.Lock()
		delete(c.inflight, key)
		var lease *decryptedChunkLease
		if err == nil {
			entry := &decryptedChunkEntry{key: key, plain: plain, raw: raw, lastUsed: time.Now(), readers: 1}
			if !c.closed && c.maxEntries > 0 && entry.size() <= c.maxBytes {
				entry.element = c.lru.PushFront(entry)
				c.entries[key] = entry
				c.bytes += entry.size()
				c.evictCapacityLocked()
				c.scheduleExpiryLocked()
			}
			// Non-resident entries also live until their sole lease is released.
			lease = &decryptedChunkLease{cache: c, entry: entry}
		} else {
			clearSlice(plain)
			if raw != nil {
				c.retired = append(c.retired, raw)
			}
		}
		close(load.done)
		c.unlock()
		return lease, err
	}
}

// Use the LRU victim as a local reuse signal. If the evicted entry
// was hot, decode its replacement once instead of repeatedly seeking CTR.
func (c *decryptedChunkCache) preferRawLocked(size int) bool {
	if c.maxEntries <= 0 || size >= c.maxBytes || (len(c.entries) < c.maxEntries && c.bytes+size <= c.maxBytes) {
		return false
	}
	oldest := c.lru.Back()
	if oldest == nil {
		return false
	}
	victim := oldest.Value.(*decryptedChunkEntry)
	// A RAW format byte must not force another eviction at the boundary.
	return victim.hits < promoteHits && c.bytes-victim.size()+size < c.maxBytes
}

// promote replaces the resident value without changing any pinned view.
// If the entry expired or was replaced during decode, discard the result.
func (c *decryptedChunkCache) promote(old *decryptedChunkEntry, plain []byte) {
	c.mu.Lock()
	defer c.unlock()
	if plain == nil {
		old.hits = 0
		return
	}
	if old.element == nil {
		clearSlice(plain)
		return
	}
	e := &decryptedChunkEntry{key: old.key, plain: plain, hits: promoteHits, lastUsed: old.lastUsed, element: old.element}
	old.element = nil
	e.element.Value = e
	c.entries[e.key] = e
	c.bytes += e.size() - old.size()
}

func (c *decryptedChunkCache) disposeLocked(entry *decryptedChunkEntry) {
	if entry.raw != nil {
		c.retired = append(c.retired, entry.raw)
		entry.raw = nil
	}
	clearSlice(entry.plain)
	entry.plain = nil
}

func (c *decryptedChunkCache) releaseEntry(entry *decryptedChunkEntry) {
	c.mu.Lock()
	defer c.unlock()
	entry.readers--
	if entry.readers == 0 && entry.element == nil {
		c.disposeLocked(entry)
	}
}

func (c *decryptedChunkCache) touchLocked(entry *decryptedChunkEntry, now time.Time) {
	entry.lastUsed = now
	c.lru.MoveToFront(entry.element)
}

func (c *decryptedChunkCache) evictCapacityLocked() {
	for len(c.entries) > c.maxEntries || c.bytes > c.maxBytes {
		oldest := c.lru.Back()
		if oldest == nil {
			return
		}
		c.retireLocked(oldest.Value.(*decryptedChunkEntry))
	}
}

func (c *decryptedChunkCache) expireLocked(now time.Time) {
	if c.idleTTL <= 0 {
		for oldest := c.lru.Back(); oldest != nil; oldest = c.lru.Back() {
			c.retireLocked(oldest.Value.(*decryptedChunkEntry))
		}
		return
	}
	for {
		oldest := c.lru.Back()
		if oldest == nil {
			return
		}
		entry := oldest.Value.(*decryptedChunkEntry)
		if now.Sub(entry.lastUsed) < c.idleTTL {
			return
		}
		c.retireLocked(entry)
	}
}

func (c *decryptedChunkCache) retireLocked(entry *decryptedChunkEntry) {
	if entry.element == nil {
		return
	}
	c.lru.Remove(entry.element)
	entry.element = nil
	delete(c.entries, entry.key)
	c.bytes -= entry.size()
	if entry.readers == 0 {
		c.disposeLocked(entry)
	}
}

// scheduleExpiryLocked keeps at most one active timer. Hits do not reset it:
// an early wake-up is cheap and recomputes the next oldest deadline, avoiding
// one timer allocation per cache hit on the page-fault hot path.
func (c *decryptedChunkCache) scheduleExpiryLocked() {
	if c.closed || c.timer != nil || c.lru.Len() == 0 {
		return
	}
	oldest := c.lru.Back().Value.(*decryptedChunkEntry)
	delay := time.Until(oldest.lastUsed.Add(c.idleTTL))
	if delay < 0 {
		delay = 0
	}
	c.timer = time.AfterFunc(delay, c.expireIdle)
}

func (c *decryptedChunkCache) expireIdle() {
	now := time.Now()
	c.mu.Lock()
	c.timer = nil
	if !c.closed {
		c.expireLocked(now)
		c.scheduleExpiryLocked()
	}
	c.unlock()
}

func (c *decryptedChunkCache) close() {
	c.mu.Lock()
	defer c.unlock()
	if c.closed {
		return
	}
	c.closed = true
	if c.timer != nil {
		c.timer.Stop()
		c.timer = nil
	}
	for oldest := c.lru.Back(); oldest != nil; oldest = c.lru.Back() {
		c.retireLocked(oldest.Value.(*decryptedChunkEntry))
	}
}
