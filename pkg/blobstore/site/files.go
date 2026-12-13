package site

import (
	"container/list"
	"context"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/buildbarn/bb-storage/pkg/digest"
)

// A best-effort read cache for the shared shard. It never owns data and
// never writes to the local cold store. The configured directory is private.
type readCache struct {
	mu          sync.Mutex
	root        string
	limit, used int64
	items       map[string]*list.Element
	pending     map[string]chan struct{}
	order       list.List
}
type cachedFile struct {
	name string
	size int64
}

func cacheDir(root string, limit int64) (*readCache, error) {
	if root == "" && limit == 0 {
		return nil, nil
	}
	if !filepath.IsAbs(root) || limit <= 0 {
		return nil, os.ErrInvalid
	}
	if e := os.MkdirAll(root, 0700); e != nil {
		return nil, e
	}
	entries, e := os.ReadDir(root)
	if e != nil {
		return nil, e
	}
	c := &readCache{root: root, limit: limit, items: make(map[string]*list.Element), pending: make(map[string]chan struct{})}
	for _, f := range entries {
		if !f.Type().IsRegular() {
			continue
		}
		name := f.Name()
		if strings.HasPrefix(name, ".incoming-") {
			if err := os.Remove(filepath.Join(root, name)); err != nil {
				return nil, err
			}
			continue
		}
		if len(name) != 64 || strings.Trim(name, "0123456789abcdef") != "" {
			continue
		}
		info, e := f.Info()
		if e != nil {
			return nil, e
		}
		c.used += info.Size()
		c.items[name] = c.order.PushFront(cachedFile{name, info.Size()})
	}
	if !c.makeRoom(0) {
		return nil, os.ErrInvalid
	}
	return c, nil
}
func (c *readCache) remove(name string) bool {
	el := c.items[name]
	if el == nil {
		return true
	}
	err := os.Remove(filepath.Join(c.root, name))
	if err != nil && !os.IsNotExist(err) {
		return false
	}
	c.used -= el.Value.(cachedFile).size
	c.order.Remove(el)
	delete(c.items, name)
	return true
}
func (c *readCache) makeRoom(n int64) bool {
	if n > c.limit {
		return false
	}
	for c.used+n > c.limit || c.order.Len()+len(c.pending) >= 65536 {
		old := c.order.Back()
		if old == nil || !c.remove(old.Value.(cachedFile).name) {
			return false
		}
	}
	return true
}
func (c *readCache) open(d digest.Digest) *os.File {
	if c == nil {
		return nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.openLocked(d)
}
func (c *readCache) openLocked(d digest.Digest) *os.File {
	name := d.GetHashString()
	el := c.items[name]
	if el == nil {
		return nil
	}
	f, err := os.Open(filepath.Join(c.root, name))
	if err == nil {
		var info os.FileInfo
		info, err = f.Stat()
		if err == nil && (!info.Mode().IsRegular() || info.Size() != d.GetSizeBytes()) {
			err = os.ErrInvalid
		}
	}
	if err != nil || el.Value.(cachedFile).size != d.GetSizeBytes() {
		if f != nil {
			f.Close()
		}
		c.remove(name)
		return nil
	}
	c.order.MoveToFront(el)
	return f
}
func (c *readCache) invalidate(name string) {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.remove(name)
}

type fill struct {
	io.ReadCloser
	c       *readCache
	name    string
	size    int64
	tmp     *os.File
	written int64
	done    bool
}

// Do not let cache I/O errors corrupt a healthy read. Commit is possible
// only from Buildbarn's post-checksum callback, never on a partial read.
func (c *readCache) begin(d digest.Digest, r io.ReadCloser) *fill {
	f := &fill{ReadCloser: r, name: d.GetHashString(), size: d.GetSizeBytes()}
	if c == nil {
		return f
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.reserveLocked(f)
}
func (c *readCache) reserveLocked(f *fill) *fill {
	if c.items[f.name] != nil || c.pending[f.name] != nil || len(c.pending) >= 64 || !c.makeRoom(f.size) {
		return f
	}
	file, err := os.CreateTemp(c.root, ".incoming-")
	if err != nil {
		return f
	}
	c.pending[f.name] = make(chan struct{})
	c.used += f.size
	f.c = c
	f.tmp = file
	return f
}

// Reserve the fill before opening an S3 stream. A waiting read never
// consumes a gateway connection. An abandoned reader cannot hold the
// entire key indefinitely. After the grace period callers bypass the LRU.
func (c *readCache) lookup(ctx context.Context, d digest.Digest) (*os.File, *fill, error) {
	f := &fill{name: d.GetHashString(), size: d.GetSizeBytes()}
	if c == nil || f.size > c.limit {
		return nil, f, nil
	}
	var wait <-chan time.Time
	for {
		c.mu.Lock()
		if file := c.openLocked(d); file != nil {
			c.mu.Unlock()
			return file, nil, nil
		}
		ch := c.pending[f.name]
		if ch == nil {
			c.reserveLocked(f)
			c.mu.Unlock()
			return nil, f, nil
		}
		c.mu.Unlock()
		if wait == nil {
			wait = time.After(15 * time.Second)
		}
		select {
		case <-ctx.Done():
			return nil, nil, ctx.Err()
		case <-wait:
			return nil, f, nil
		case <-ch:
		}
	}
}
func (f *fill) Read(p []byte) (int, error) {
	n, e := f.ReadCloser.Read(p)
	if n > 0 && f.tmp != nil && !f.done {
		if m, err := f.tmp.Write(p[:n]); err != nil || m != n {
			f.finish(false)
		} else {
			f.written += int64(n)
		}
	}
	return n, e
}
func (f *fill) finish(valid bool) {
	if f.tmp == nil || f.done {
		return
	}
	f.done = true
	c := f.c
	err := f.tmp.Close()
	c.mu.Lock()
	defer c.mu.Unlock()
	close(c.pending[f.name])
	delete(c.pending, f.name)
	if valid && err == nil && f.written == f.size && os.Rename(f.tmp.Name(), filepath.Join(c.root, f.name)) == nil {
		c.items[f.name] = c.order.PushFront(cachedFile{f.name, f.size})
	} else {
		os.Remove(f.tmp.Name())
		c.used -= f.size
	}
}
func (f *fill) Close() error { f.finish(false); return f.ReadCloser.Close() }
