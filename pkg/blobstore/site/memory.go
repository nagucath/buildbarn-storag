package site

import (
	"container/list"
	"context"
	"github.com/buildbarn/bb-storage/pkg/blobstore/buffer"
	"github.com/buildbarn/bb-storage/pkg/digest"
	"google.golang.org/grpc/status"
	"io"
	"sync"
	"time"
)

type entry struct {
	hash string
	data []byte
}
type memory struct {
	sync.Mutex
	used, limit, reserved int64
	recent                list.List
	items                 map[string]*list.Element
	loading               map[string]chan struct{}
}

func newMemory(n int64) *memory {
	if n == 0 {
		return nil
	}
	return &memory{limit: n, items: make(map[string]*list.Element), loading: make(map[string]chan struct{})}
}

// The caller holds the cache lock. Reserve space before allocating any
// payload, including fills that may end up being discarded.
func (m *memory) makeRoom(size int64) {
	for m.used+m.reserved+size > m.limit || m.recent.Len()+len(m.loading) >= 16384 {
		el := m.recent.Back()
		o := el.Value.(entry)
		m.used -= int64(len(o.data))
		delete(m.items, o.hash)
		m.recent.Remove(el)
	}
}

// Stream the first read. Waiters share the bytes only after verification.
// Reserve at most a quarter of the budget for all in-flight captures.
func (m *memory) lookup(ctx context.Context, d digest.Digest) (buffer.Buffer, *capture) {
	if m == nil || d.GetSizeBytes() > m.limit/4 {
		return nil, nil
	}
	k := d.GetHashString()
	var wait <-chan time.Time
	for {
		m.Lock()
		if el := m.items[k]; el != nil {
			m.recent.MoveToFront(el)
			data := el.Value.(entry).data
			m.Unlock()
			events.WithLabelValues("memory_read").Inc()
			return buffer.NewCASBufferFromByteSlice(d, data, buffer.BackendProvided(buffer.Irreparable(d))), nil
		}
		if ch := m.loading[k]; ch != nil {
			m.Unlock()
			if wait == nil {
				wait = time.After(15 * time.Second)
			}
			select {
			case <-wait:
				return nil, nil
			case <-ctx.Done():
				return buffer.NewBufferFromError(status.FromContextError(ctx.Err()).Err()), nil
			case <-ch:
				continue
			}
		}
		if m.reserved+d.GetSizeBytes() > m.limit/4 || len(m.loading) >= 64 {
			m.Unlock()
			return nil, nil
		}
		m.makeRoom(d.GetSizeBytes())
		m.loading[k] = make(chan struct{})
		m.reserved += d.GetSizeBytes()
		m.Unlock()
		return nil, &capture{owner: m, d: d}
	}
}

type capture struct {
	io.ReadCloser
	owner *memory
	d     digest.Digest
	data  []byte
	done  sync.Once
}

func (c *capture) Read(p []byte) (int, error) {
	n, e := c.ReadCloser.Read(p)
	if n > 0 {
		if c.data == nil {
			c.data = make([]byte, 0, int(c.d.GetSizeBytes()))
		}
		if n <= cap(c.data)-len(c.data) {
			c.data = append(c.data, p[:n]...)
		}
	}
	return n, e
}
func (c *capture) finish(ok bool) {
	if c == nil {
		return
	}
	c.done.Do(func() {
		m := c.owner
		k := c.d.GetHashString()
		m.Lock()
		defer m.Unlock()
		m.reserved -= c.d.GetSizeBytes()
		if ok && int64(len(c.data)) == c.d.GetSizeBytes() {
			m.used += c.d.GetSizeBytes()
			m.items[k] = m.recent.PushFront(entry{k, c.data})
		}
		c.data = nil
		close(m.loading[k])
		delete(m.loading, k)
	})
}
func (c *capture) Close() error { c.finish(false); return c.ReadCloser.Close() }
