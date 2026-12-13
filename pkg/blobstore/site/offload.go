package site

import (
	"bytes"
	"container/list"
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/buildbarn/bb-storage/pkg/blobstore/buffer"
	"github.com/buildbarn/bb-storage/pkg/digest"
	"github.com/prometheus/client_golang/prometheus"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	hotEntries   = 131072
	packBytes    = 4 << 20
	batchBytes   = 128 << 20
	batchObjects = 4096
)

var (
	hotUsage   = prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: "buildbarn_site_hot_bytes", Help: "Local hot tier bytes by state."}, []string{"state"})
	hotCount   = prometheus.NewGauge(prometheus.GaugeOpts{Name: "buildbarn_site_hot_objects", Help: "Published local hot objects."})
	hotTraffic = prometheus.NewCounterVec(prometheus.CounterOpts{Name: "buildbarn_site_hot_transfer_bytes_total", Help: "Validated local hot tier transfers."}, []string{"operation"})
)

// A published NVMe entry can be the sole copy. Recover small objects
// from the append log and large objects from their immutable names.
// Every selected entry stays live through the cold checkpoint.
type hotPool struct {
	root           string
	limit, block   int64
	checkpoint     func() error
	mu             sync.Mutex
	used, reserved int64
	names          map[item]*list.Element
	pending        map[item]chan struct{}
	order          list.List
	wake, changed  chan struct{}
	draining       bool
	waiting        map[*item]struct{}
	small          *smallLog
	commits        chan *smallWrite
	writer         sync.Mutex
	inlineBytes    int64
}

type hotEntry struct {
	key     item
	version uint64
	inline  bool
}

func hotName(i item) string { return i.Hash + "." + strconv.FormatInt(i.Size, 10) }

func syncDirectory(dir string) error {
	f, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer f.Close()
	return f.Sync()
}

func newHotPool(root string, limit, block int64, checkpoint func() error) (*hotPool, error) {
	if !filepath.IsAbs(root) || filepath.Clean(root) != root || root == "/" || limit < 1 || limit > 1<<50 || block <= 0 || checkpoint == nil {
		return nil, errors.New("invalid NVMe offload settings")
	}
	if err := os.Mkdir(root, 0700); err == nil {
		if err := syncDirectory(filepath.Dir(root)); err != nil {
			return nil, err
		}
	} else if !os.IsExist(err) {
		return nil, err
	}
	info, err := os.Lstat(root)
	if err != nil {
		return nil, err
	}
	if !info.IsDir() || info.Mode().Perm()&0077 != 0 {
		return nil, errors.New("NVMe hot tier requires a private directory")
	}
	h := &hotPool{root: root, limit: limit, block: min(block, 5<<30), waiting: make(map[*item]struct{}), checkpoint: checkpoint, names: make(map[item]*list.Element), pending: make(map[item]chan struct{}), wake: make(chan struct{}, 1), changed: make(chan struct{})}
	entries, err := os.ReadDir(root)
	if err != nil {
		return nil, err
	}
	type recovered struct {
		key      item
		modified time.Time
	}
	var files []recovered
	for _, f := range entries {
		name := f.Name()
		if !f.Type().IsRegular() {
			return nil, errors.New("unexpected entry in hot tier")
		}
		if name == inlineFile {
			continue
		}
		if strings.HasPrefix(name, ".incoming-") {
			if err := os.Remove(filepath.Join(root, name)); err != nil {
				return nil, err
			}
			continue
		}
		hash, n, _ := strings.Cut(name, ".")
		size, e := strconv.ParseInt(n, 10, 64)
		key := item{hash, size}
		if _, err := key.digest(); err != nil || e != nil || size > block || hotName(key) != name || strings.ToLower(hash) != hash {
			return nil, fmt.Errorf("unrecognized hot tier file %q", name)
		}
		st, e := f.Info()
		if e != nil {
			return nil, e
		}
		if st.Size() != size {
			// A replay can be lost on power failure. Never advertise a truncated
			// object or let that one digest prevent all other keys recovering.
			events.WithLabelValues("hot_corrupt").Inc()
			if err := os.Remove(filepath.Join(root, name)); err != nil {
				return nil, err
			}
			continue
		}
		files = append(files, recovered{key, st.ModTime()})
	}
	sort.Slice(files, func(i, j int) bool { return files[i].modified.Before(files[j].modified) })
	for _, f := range files {
		h.add(f.key, false)
	}
	if err := h.openSmall(); err != nil {
		return nil, err
	}
	events.WithLabelValues("hot_recovered").Add(float64(len(h.names)))
	h.measure()
	h.signal()
	return h, nil
}
func (h *hotPool) add(key item, inline bool) {
	if inline {
		h.inlineBytes += key.Size
	}
	h.names[key] = h.order.PushFront(&hotEntry{key: key, inline: inline})
	h.used += key.Size
}
func (h *hotPool) measure() {
	hotUsage.WithLabelValues("used").Set(float64(h.used))
	hotUsage.WithLabelValues("reserved").Set(float64(h.reserved))
	hotUsage.WithLabelValues("limit").Set(float64(h.limit))
	hotCount.Set(float64(len(h.names)))
}
func (h *hotPool) signal() {
	select {
	case h.wake <- struct{}{}:
	default:
	}
}
func (h *hotPool) notify() {
	close(h.changed)
	h.changed = make(chan struct{})
	h.measure()
	h.signal()
}
func (h *hotPool) contains(d digest.Digest) bool {
	if h == nil || !eligible(d) {
		return false
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.names[id(d)] != nil
}
func (h *hotPool) open(key item, touch bool) (io.ReadCloser, *hotEntry, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	el := h.names[key]
	if el == nil {
		return nil, nil, nil
	}
	e := el.Value.(*hotEntry)
	if touch {
		e.version++
		h.order.MoveToFront(el)
	}
	if e.inline {
		r, err := h.readSmall(key)
		return r, e, err
	}
	f, err := os.Open(filepath.Join(h.root, hotName(key)))
	return f, e, err
}
func (h *hotPool) retire(e *hotEntry, version uint64, force bool) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	el := h.names[e.key]
	if el == nil || el.Value != e || !force && e.version != version {
		return nil
	}
	if e.inline {
		h.writer.Lock()
		err := h.small.appendBatch([]*smallWrite{{key: e.key}})
		h.writer.Unlock()
		if err != nil {
			return err
		}
	} else if err := os.Remove(filepath.Join(h.root, hotName(e.key))); err != nil && !os.IsNotExist(err) {
		return err
	}
	h.drop(e)
	h.notify()
	return nil
}
func (h *hotPool) drop(e *hotEntry) {
	if e.inline {
		h.inlineBytes -= e.key.Size
	}
	h.order.Remove(h.names[e.key])
	delete(h.names, e.key)
	h.used -= e.key.Size
}
func (h *hotPool) corrupt(e *hotEntry) {
	events.WithLabelValues("hot_corrupt").Inc()
	if err := h.retire(e, 0, true); err != nil {
		log.Print("invalid hot object: ", err)
	}
}

// Reserve before taking any input. A concurrent PUT validates its own
// stream even when another request has already installed the same key.
// A replay is speculative and must not delay or displace a foreground PUT.
func (h *hotPool) reserve(ctx context.Context, key item, replay bool) (bool, error) {
	var timeout <-chan time.Time
	registered := false
	for {
		if err := ctx.Err(); err != nil {
			return false, status.FromContextError(err).Err()
		}
		h.mu.Lock()
		if el := h.names[key]; el != nil {
			if !replay {
				h.order.MoveToFront(el)
				el.Value.(*hotEntry).version++
			}
			h.mu.Unlock()
			return false, nil
		}
		wait := h.pending[key]
		if wait == nil {
			n := len(h.names) + len(h.pending)
			total := h.used + h.reserved + key.Size
			if replay && (total > h.limit || n >= hotEntries*85/100 || len(h.pending) >= 64 || h.draining) {
				h.mu.Unlock()
				return false, nil
			}
			if total <= h.limit && n < hotEntries && len(h.pending) < 128 {
				delete(h.waiting, &key)
				h.reserved += key.Size
				h.pending[key] = make(chan struct{})
				h.measure()
				h.mu.Unlock()
				return true, nil
			}
			if total > h.limit || n >= hotEntries {
				if !registered {
					registered = true
					h.waiting[&key] = struct{}{}
					defer func() { h.mu.Lock(); delete(h.waiting, &key); h.mu.Unlock() }()
				}
				h.signal()
			}
			wait = h.changed
		}
		h.mu.Unlock()
		if replay {
			return false, nil
		}
		if timeout == nil {
			timeout = time.After(30 * time.Second)
			events.WithLabelValues("hot_wait").Inc()
		}
		select {
		case <-ctx.Done():
			return false, status.FromContextError(ctx.Err()).Err()
		case <-timeout:
			return false, status.Error(codes.ResourceExhausted, "NVMe hot tier busy")
		case <-wait:
		}
	}
}
func (h *hotPool) finish(key item, ok, inline bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if ok {
		h.add(key, inline)
	}
	close(h.pending[key])
	delete(h.pending, key)
	h.reserved -= key.Size
	h.notify()
}

func (h *hotPool) put(ctx context.Context, d digest.Digest, b buffer.Buffer) error {
	key := id(d)
	own, err := h.reserve(ctx, key, false)
	if err != nil {
		b.Discard()
		return err
	}
	if !own {
		events.WithLabelValues("hot_duplicate").Inc()
		return b.IntoWriter(io.Discard)
	}
	ok := false
	h.mu.Lock()
	inline := key.Size <= inlineLimit && h.inlineBytes < inlineBudget
	h.mu.Unlock()
	defer func() { h.finish(key, ok, inline) }()
	if inline {
		data, err := b.ToByteSlice(inlineLimit)
		if err != nil {
			return err
		}
		if err := ctx.Err(); err != nil {
			return status.FromContextError(err).Err()
		}
		if err := h.putSmall(d, data); err != nil {
			return err
		}
	} else if err := h.putFile(ctx, key, b); err != nil {
		return err
	}
	ok = true
	events.WithLabelValues("hot_put").Inc()
	hotTraffic.WithLabelValues("put").Add(float64(key.Size))
	return nil
}
func (h *hotPool) putFile(ctx context.Context, key item, b buffer.Buffer) error {
	f, err := os.CreateTemp(h.root, ".incoming-")
	if err != nil {
		b.Discard()
		return err
	}
	defer os.Remove(f.Name())
	// Validate the stream before publication. The upstream CAS buffer
	// checks both size and hash as it writes, including streamed uploads.
	err = b.IntoWriter(f)
	if err == nil {
		err = status.FromContextError(ctx.Err()).Err()
	}
	if err == nil {
		err = f.Sync()
	}
	if e := f.Close(); err == nil {
		err = e
	}
	if err != nil {
		return err
	}
	name := filepath.Join(h.root, hotName(key))
	if err = os.Rename(f.Name(), name); err != nil {
		return err
	}
	if err = syncDirectory(h.root); err != nil {
		_ = os.Remove(name)
		return err
	}
	return nil
}

// Replay uses the same file format. It is opportunistic, and an abandoned
// or failed read must never publish a prefix. The cold copy still exists.
type replayReader struct {
	io.ReadCloser
	pool    *hotPool
	key     item
	tmp     *os.File
	written int64
}

func (r *replayReader) Read(p []byte) (int, error) {
	n, err := r.ReadCloser.Read(p)
	if n > 0 && r.tmp != nil {
		if m, e := r.tmp.Write(p[:n]); e != nil || m != n {
			r.finish(false)
		} else {
			r.written += int64(n)
		}
	}
	return n, err
}
func (r *replayReader) Close() error { r.finish(false); return r.ReadCloser.Close() }
func (r *replayReader) finish(valid bool) {
	f := r.tmp
	if f == nil {
		return
	}
	r.tmp = nil
	ok := f.Close() == nil && valid && r.written == r.key.Size && os.Rename(f.Name(), filepath.Join(r.pool.root, hotName(r.key))) == nil
	if !ok {
		_ = os.Remove(f.Name())
	} else {
		events.WithLabelValues("hot_replay").Inc()
		hotTraffic.WithLabelValues("replay").Add(float64(r.key.Size))
	}
	r.pool.finish(r.key, ok, false)
}

func (h *hotPool) replay(ctx context.Context, d digest.Digest, b buffer.Buffer, done buffer.DataIntegrityCallback) buffer.Buffer {
	if h != nil && d.GetSizeBytes() <= h.block {
		k := id(d)
		if own, _ := h.reserve(ctx, k, true); own {
			f, err := os.CreateTemp(h.root, ".incoming-")
			if err == nil {
				r := &replayReader{ReadCloser: b.ToReader(), pool: h, key: k, tmp: f}
				return buffer.NewCASBufferFromReader(d, r, buffer.BackendProvided(func(ok bool) { r.finish(ok); done(ok) }))
			}
			h.finish(k, false, false)
		}
	}
	return buffer.ObserveCASRead(d, b, done)
}

type coldCandidate struct {
	entry   *hotEntry
	version uint64
	d       digest.Digest
}

// Hysteresis prevents a cold write for every insertion near capacity.
// An unusually large pending PUT can lower the target temporarily.
func (h *hotPool) selectCold() []coldCandidate {
	h.mu.Lock()
	defer h.mu.Unlock()
	n := len(h.names)
	var want int64
	for key := range h.waiting {
		want = max(want, key.Size)
	}
	full := h.used+h.reserved+want > h.limit || n+len(h.pending) >= hotEntries
	if full || h.used >= h.limit*85/100 || n >= hotEntries*85/100 {
		h.draining = true
	}
	if !h.draining {
		return nil
	}
	target := min(h.limit*70/100, h.limit-h.reserved-want)
	if h.used <= target && n <= hotEntries*70/100 {
		h.draining = false
		return nil
	}
	var batch []coldCandidate
	var size int64
	for el := h.order.Back(); el != nil && (h.used-size > target || n-len(batch) > hotEntries*70/100); el = el.Prev() {
		e := el.Value.(*hotEntry)
		if len(batch) >= batchObjects || size > 0 && size+e.key.Size > batchBytes {
			break
		}
		d, _ := e.key.digest()
		batch = append(batch, coldCandidate{e, e.version, d})
		size += e.key.Size
	}
	return batch
}

func (s *store) offload(ctx context.Context, batch []coldCandidate) error {
	h := s.hot
	var pack bytes.Buffer
	var ds []digest.Digest
	flush := func() error {
		if len(ds) == 0 {
			return nil
		}
		if err := s.index.PutPack(ds, pack.Bytes()); err != nil {
			return err
		}
		events.WithLabelValues("cold_pack").Inc()
		hotTraffic.WithLabelValues("offload").Add(float64(pack.Len()))
		pack.Reset()
		ds = ds[:0]
		return nil
	}
	for _, c := range batch {
		if err := ctx.Err(); err != nil {
			return err
		}
		d := c.d
		// Skip completed writes after a failed checkpoint or restart,
		// and never reintroduce a key retired to the shared shard.
		if s.index.Shared(d) || s.index.Local(d) {
			continue
		}
		size := d.GetSizeBytes()
		if int64(pack.Len())+size > min(int64(packBytes), h.block) {
			if err := flush(); err != nil {
				return err
			}
		}
		f, e, err := h.open(c.entry.key, false)
		if err != nil {
			if os.IsNotExist(err) {
				h.corrupt(e)
			}
			return err
		}
		if f == nil {
			continue
		}
		if e != c.entry {
			f.Close()
			continue
		}
		b := buffer.NewCASBufferFromReader(d, f, buffer.BackendProvided(func(ok bool) {
			if !ok {
				h.corrupt(e)
			}
		}))
		if size > packBytes {
			if err := s.BlobAccess.Put(ctx, d, b); err != nil {
				return err
			}
			events.WithLabelValues("cold_stream").Inc()
			hotTraffic.WithLabelValues("offload").Add(float64(size))
		} else {
			if err := b.IntoWriter(&pack); err != nil {
				return err
			}
			ds = append(ds, d)
		}
	}
	if err := flush(); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := h.checkpoint(); err != nil {
		return err
	}
	events.WithLabelValues("cold_checkpoint").Inc()
	var lost bool
	var inline []coldCandidate
	for _, c := range batch {
		// The bounded hash table may drop an insertion on probe
		// exhaustion. Keep that digest on NVMe for the next pass.
		if !s.index.Shared(c.d) && !s.index.Local(c.d) {
			lost = true
			continue
		}
		if c.entry.inline {
			inline = append(inline, c)
			continue
		}
		if err := h.retire(c.entry, c.version, false); err != nil {
			return err
		}
	}
	if err := h.removeSmall(inline); err != nil {
		return err
	}
	if err := syncDirectory(h.root); err != nil {
		return err
	}
	if lost {
		return errors.New("cold index did not retain all keys")
	}
	return nil
}
func (s *store) offloadLoop(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-s.hot.wake:
		}
		for ctx.Err() == nil {
			batch := s.hot.selectCold()
			if len(batch) == 0 {
				break
			}
			if err := s.offload(ctx, batch); err != nil {
				if ctx.Err() != nil {
					return
				}
				events.WithLabelValues("cold_retry").Inc()
				log.Printf("site offload retry with NVMe copies retained: %v", err)
				select {
				case <-ctx.Done():
					return
				case <-time.After(2 * time.Second):
				}
			}
		}
	}
}
