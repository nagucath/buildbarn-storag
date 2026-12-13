package site

import (
	"container/list"
	"context"
	"crypto/sha256"
	"hash/fnv"
	"log"
	"sync"
	"time"

	remote "github.com/bazelbuild/remote-apis/build/bazel/remote/execution/v2"
	"github.com/buildbarn/bb-storage/pkg/digest"
	"google.golang.org/grpc/metadata"
)

const (
	// Keep a bounded, lossy working set of reuse signals. None are owners.
	maxSamples = 262144
	maxHints   = 8192
	lifetime   = 7 * 24 * time.Hour
)

type sample struct {
	key                  [32]byte
	first, last, attempt time.Time
	scope                uint64
	hits                 int
	multi, peer, queued  bool
}
type heat struct {
	mu    sync.Mutex
	reads map[[32]byte]*list.Element
	order list.List
	hints []item
	todo  chan digest.Digest
	gap   time.Duration
}

func newHeat(gap time.Duration) *heat {
	return &heat{reads: make(map[[32]byte]*list.Element), todo: make(chan digest.Digest, 1024), gap: gap}
}
func scope(ctx context.Context, d digest.Digest) uint64 {
	h := fnv.New64a()
	_, _ = h.Write([]byte(d.GetInstanceName().String()))
	// Optional explicit project identity. Never export project strings.
	if values := metadata.ValueFromIncomingContext(ctx, "x-buildbarn-project"); len(values) == 1 && len(values[0]) <= 128 {
		_, _ = h.Write([]byte{0})
		_, _ = h.Write([]byte(values[0]))
	}
	return h.Sum64()
}
func (h *heat) seen(d digest.Digest, project uint64, peer bool, now time.Time) {
	if d.GetDigestFunction().GetEnumValue() != remote.DigestFunction_SHA256 || d.GetSizeBytes() <= 0 || d.GetSizeBytes() > 5<<30 {
		return
	}
	k := sha256.Sum256([]byte(d.GetKey(digest.KeyWithoutInstance)))
	h.mu.Lock()
	defer h.mu.Unlock()
	el := h.reads[k]
	if el == nil {
		if h.order.Len() >= maxSamples {
			last := h.order.Back()
			delete(h.reads, last.Value.(*sample).key)
			h.order.Remove(last)
		}
		el = h.order.PushFront(&sample{key: k, first: now})
		h.reads[k] = el
	}
	h.order.MoveToFront(el)
	v := el.Value.(*sample)
	if now.Sub(v.first) > lifetime && !v.queued {
		*v = sample{key: k, first: now}
	}
	if peer {
		v.peer = true
	} else {
		if v.hits == 0 {
			v.scope = project
		} else if project != v.scope {
			v.multi = true
		}
		if now.Sub(v.last) >= h.gap {
			v.last = now
			v.hits++
			if (v.hits == 2 || v.hits == 4 || v.hits%16 == 0) && len(h.hints) < maxHints {
				h.hints = append(h.hints, id(d))
			}
		}
	}
	// Require sustained, independent reads. A single project needs a longer
	// baseline. Writes, FindMissing, retries and abandoned streams never count.
	if v.queued || v.hits < 3 || (!v.peer && !v.multi && (v.hits < 6 || now.Sub(v.first) < time.Hour)) || now.Sub(v.attempt) < 5*time.Minute {
		return
	}
	select {
	case h.todo <- d:
		v.queued = true
		v.attempt = now
		events.WithLabelValues("eligible").Inc()
	default:
		events.WithLabelValues("queue_full").Inc()
	}
}
func (h *heat) finish(d digest.Digest, ok bool) {
	k := sha256.Sum256([]byte(d.GetKey(digest.KeyWithoutInstance)))
	h.mu.Lock()
	defer h.mu.Unlock()
	if el := h.reads[k]; el != nil {
		if ok {
			delete(h.reads, k)
			h.order.Remove(el)
		} else {
			el.Value.(*sample).queued = false
		}
	}
}
func (h *heat) take() []item {
	h.mu.Lock()
	defer h.mu.Unlock()
	n := min(len(h.hints), pageSize)
	batch := h.hints[:n:n]
	h.hints = h.hints[n:]
	return batch
}
func (s *store) upload(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case d := <-s.heat.todo:
			if ctx.Err() != nil {
				return
			}
			e := s.promote(ctx, d)
			s.heat.finish(d, e == nil)
			if e != nil && ctx.Err() == nil {
				events.WithLabelValues("promotion_error").Inc()
				log.Printf("site promotion retained local data: %v", e)
				select {
				case <-ctx.Done():
					return
				case <-time.After(5 * time.Second):
				}
			}
		}
	}
}
