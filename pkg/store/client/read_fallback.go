package client

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/kuasar-sandbox/accelerator/pkg/readerr"
	"github.com/kuasar-sandbox/accelerator/pkg/store"
)

// This explicit prefix also works for cache-ctl's origin.store.endpoint.
// AdmitWrite and Put always use the first endpoint.
const fallbackPrefix = "read-fallback:"

func newReadFallback(raw string, pool int, timeout time.Duration) (*Client, error) {
	endpoints := strings.Split(strings.TrimPrefix(raw, fallbackPrefix), ",")
	if len(endpoints) < 2 {
		return nil, errors.New("read-fallback requires at least two endpoints")
	}
	seen := map[string]bool{}
	for i, ep := range endpoints {
		ep = strings.TrimSpace(ep)
		if ep == "" || strings.HasPrefix(ep, fallbackPrefix) || seen[normalizeTarget(ep)] {
			return nil, errors.New("read-fallback requires distinct single endpoints")
		}
		endpoints[i] = ep
		seen[normalizeTarget(ep)] = true
	}
	c, err := New(endpoints[0], pool, timeout)
	if err != nil {
		return nil, err
	}
	for _, ep := range endpoints[1:] {
		f, err := New(ep, pool, timeout)
		if err != nil {
			_ = c.Close()
			return nil, err
		}
		c.fallbacks = append(c.fallbacks, f)
	}
	return c, nil
}

func (c *Client) getWithFallback(ctx context.Context, p store.Partition, k store.ContentKey) (bool, []byte, error) {
	found, b, err := c.get(ctx, p, k)
	if found || readerr.IsPermanent(err) {
		return found, b, err
	}
	for _, f := range c.fallbacks {
		if e := ctx.Err(); e != nil {
			return false, nil, e
		}
		ok, data, e := f.get(ctx, p, k)
		if ok || readerr.IsPermanent(e) {
			return ok, data, e
		}
		err = errors.Join(err, e)
	}
	// Do not turn a partial outage into an authoritative miss.
	return false, nil, err
}
