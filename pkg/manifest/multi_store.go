package manifest

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/kuasar-sandbox/accelerator/pkg/store"
	storeclient "github.com/kuasar-sandbox/accelerator/pkg/store/client"
)

const (
	WriteAll = "all"
	WriteAny = "any"
)

// StoreNames parses the public selector. No address supplied by a caller is dialed.
func StoreNames(selection, policy string) ([]string, error) {
	if policy != "" && policy != WriteAll && policy != WriteAny {
		return nil, fmt.Errorf("write_policy must be all or any")
	}
	names := strings.Split(selection, ",")
	seen := make(map[string]bool)
	for i, name := range names {
		name = strings.TrimSpace(name)
		if name == "" || seen[name] {
			return nil, errors.New("manifest_config requires distinct non-empty store names")
		}
		seen[name] = true
		names[i] = name
	}
	return names, nil
}

// ResolveStores validates the entire selection before opening any connections.
// Aliases for a single Unix socket cannot satisfy a request for multiple copies.
func (c StoreConfig) ResolveStores(selection, policy string) ([]string, error) {
	names, err := StoreNames(selection, policy)
	if err != nil {
		return nil, err
	}
	seen := make(map[string]bool)
	for _, name := range names {
		ep := strings.TrimSpace(c.Targets[name])
		if ep == "" || strings.HasPrefix(ep, "read-fallback:") {
			return nil, fmt.Errorf("unknown or empty store target %q", name)
		}
		path := strings.TrimPrefix(ep, "unix:")
		if filepath.IsAbs(path) {
			ep = "unix:" + filepath.Clean(path)
		}
		if seen[ep] {
			return nil, fmt.Errorf("duplicate endpoint for store target %q", name)
		}
		seen[ep] = true
	}
	return names, nil
}

type storeDestination struct {
	name    string
	client  *storeclient.Client
	failure error
}

// MultiStoreWriter owns one publication (possibly several Ingest calls).
// A target that missed any required operation never rejoins this publication.
// Subsequent publications and retries must use fresh writers.
type MultiStoreWriter struct {
	targets   []*storeDestination
	policy    string
	admission store.WriteAdmission
	warn      func(string, error)
	mu        sync.Mutex // protects destination failures, never held over network I/O
	// Serialize identical keys within the publisher, including simultaneous
	// duplicate chunks, without keeping a growing index of historical puts.
	stripes [256]chan struct{}
}

// NewMultiStoreWriter concurrently admits the selected targets once. A missing
// policy requires all targets. warn may be called concurrently, once per loss.
func (c *Config) NewMultiStoreWriter(ctx context.Context, selection, policy string, warn func(string, error)) (_ *MultiStoreWriter, retErr error) {
	names, err := c.Store.ResolveStores(selection, policy)
	if err != nil {
		return nil, err
	}
	timeout, err := parseTimeout(c.Store.Timeout, defaultStoreTimeout)
	if err != nil || timeout < 0 {
		return nil, errors.New("invalid store.timeout")
	}
	gen := store.Generation(c.Manifest.WriteGeneration)
	if gen != "" {
		if err := store.ValidateGeneration(gen); err != nil {
			return nil, err
		}
	}
	w := &MultiStoreWriter{policy: policy, warn: warn}
	for i := range w.stripes {
		w.stripes[i] = make(chan struct{}, 1)
	}
	defer func() {
		if retErr != nil {
			_ = w.Close()
		}
	}()
	for _, name := range names {
		client, err := storeclient.New(strings.TrimSpace(c.Store.Targets[name]), c.Store.Pool, timeout)
		if err != nil {
			return nil, fmt.Errorf("store target %q: %w", name, err)
		}
		w.targets = append(w.targets, &storeDestination{name: name, client: client})
	}
	var mu sync.Mutex
	var mismatch bool
	err = w.run(ctx, func(d *storeDestination) error {
		var ad store.WriteAdmission
		var e error
		if gen == "" {
			ad, e = d.client.AdmitWrite(ctx)
		} else {
			ad, e = d.client.AdmitWriteFor(ctx, gen)
		}
		if e != nil {
			return e
		}
		mu.Lock()
		defer mu.Unlock()
		if w.admission.Generation == "" {
			w.admission = ad
		} else if w.admission != ad {
			mismatch = true
		}
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("admit stores: %w", err)
	}
	if mismatch {
		return nil, errors.New("selected stores admitted different generations or salts")
	}
	return w, nil
}

func (w *MultiStoreWriter) run(ctx context.Context, op func(*storeDestination) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	var wg sync.WaitGroup
	w.mu.Lock()
	for _, d := range w.targets {
		if d.failure != nil {
			continue
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			err := op(d)
			if err == nil {
				return
			}
			w.mu.Lock()
			first := d.failure == nil
			if first {
				d.failure = fmt.Errorf("store %q: %w", d.name, err)
			}
			w.mu.Unlock()
			if first && w.warn != nil {
				w.warn(d.name, err)
			}
		}()
	}
	w.mu.Unlock()
	wg.Wait()
	return w.check(ctx)
}

func (w *MultiStoreWriter) check(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	var errs []error
	for _, d := range w.targets {
		if d.failure != nil {
			errs = append(errs, d.failure)
		}
	}
	if w.policy == WriteAny && len(errs) < len(w.targets) {
		return nil
	}
	return errors.Join(errs...)
}

// RunOnStores includes a graph publication or verification in the same
// success decision as Put. The callback must be safe for concurrent use.
func (w *MultiStoreWriter) RunOnStores(ctx context.Context, op func(name string) error) error {
	return w.run(ctx, func(d *storeDestination) error { return op(d.name) })
}

// ActiveStores returns a snapshot in request order. Record it only after the
// final required operation succeeds and all concurrent writers have finished.
func (w *MultiStoreWriter) ActiveStores() []string {
	w.mu.Lock()
	defer w.mu.Unlock()
	var names []string
	for _, d := range w.targets {
		if d.failure == nil {
			names = append(names, d.name)
		}
	}
	return names
}

func (w *MultiStoreWriter) PoolSize() int { return w.targets[0].client.PoolSize() }
func (w *MultiStoreWriter) AdmitWrite(ctx context.Context) (store.WriteAdmission, error) {
	return w.admission, w.check(ctx)
}
func (w *MultiStoreWriter) Put(ctx context.Context, ad store.WriteAdmission, p store.Partition, k store.ContentKey, data []byte) (bool, error) {
	if ad != w.admission {
		return false, errors.New("store admission changed during publication")
	}
	// Independent streams may share a stripe. A canceled waiter must be
	// able to exit even if another stream has an unbounded RPC in flight.
	stripe := w.stripes[k[0]]
	select {
	case stripe <- struct{}{}:
		defer func() { <-stripe }()
	case <-ctx.Done():
		return false, ctx.Err()
	}
	var fresh atomic.Bool
	err := w.run(ctx, func(d *storeDestination) error {
		n, err := d.client.Put(ctx, ad, p, k, data)
		if n && err == nil {
			fresh.Store(true)
		}
		return err
	})
	if err != nil {
		return false, err
	}
	return fresh.Load(), nil
}

// Close releases all pools after the caller has stopped using the writer.
func (w *MultiStoreWriter) Close() error {
	var err error
	for _, d := range w.targets {
		err = errors.Join(err, d.client.Close())
	}
	return err
}
