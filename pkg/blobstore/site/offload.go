package site

import (
	"context"
	"errors"
	"io"
	"log"

	"github.com/buildbarn/bb-storage/pkg/blobstore/buffer"
	"github.com/buildbarn/bb-storage/pkg/digest"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/wignerStan/infra/go/storage/content/verify"
	"github.com/wignerStan/infra/go/storage/offload"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

var coldWindows = prometheus.NewHistogram(prometheus.HistogramOpts{
	Name: "buildbarn_site_cold_lookup_keys", Help: "Keys per offload index read lock before transfer and after checkpoint.",
	Buckets: prometheus.ExponentialBuckets(1, 2, 8),
})

var hotTraffic = prometheus.NewCounterVec(prometheus.CounterOpts{Name: "buildbarn_site_hot_transfer_bytes_total", Help: "Validated local hot tier transfers."}, []string{"operation"})

type hotPool struct {
	*offload.Pool
	block      int64
	checkpoint func() error
	maxObjects int
}

func newHotPool(root string, limit, block int64, checkpoint func() error) (*hotPool, error) {
	return openHotPool(root, limit, block, 0, checkpoint)
}
func openHotPool(root string, limit, block int64, maxObjects int, checkpoint func() error) (*hotPool, error) {
	if checkpoint == nil {
		return nil, errors.New("missing site checkpoint")
	}
	block = min(block, limit, 5<<30)
	policy := offload.DefaultPolicy()
	if maxObjects != 0 {
		policy.MaxObjects = maxObjects
	}
	policy.PackBytes = min(block, policy.PackBytes)
	pool, err := offload.Open(context.Background(), offload.Options{
		Directory: root, MaxBytes: limit, MaxObjectBytes: block, Policy: policy, Observe: observeTransfer,
	})
	if err != nil {
		return nil, err
	}
	return &hotPool{pool, block, checkpoint, policy.MaxObjects}, nil
}

func registerHot(h *hotPool) {
	prometheus.MustRegister(hotTraffic)
	if h == nil {
		return
	}
	prometheus.MustRegister(coldWindows)
	prometheus.MustRegister(prometheus.NewGaugeFunc(prometheus.GaugeOpts{
		Name: "buildbarn_site_hot_object_limit", Help: "Maximum number of resident and reserved hot objects.",
	}, func() float64 { return float64(h.maxObjects) }))
	for _, state := range []string{"pending", "waiting", "replays", "pressure"} {
		prometheus.MustRegister(prometheus.NewGaugeFunc(prometheus.GaugeOpts{
			Name: "buildbarn_site_hot_activity", Help: "Current hot tier operations and pressure state.", ConstLabels: prometheus.Labels{"state": state},
		}, func() float64 {
			stats := h.Stats()
			switch state {
			case "pending":
				return float64(stats.Pending)
			case "waiting":
				return float64(stats.Waiting)
			case "replays":
				return float64(stats.Replays)
			}
			if stats.Pressure {
				return 1
			}
			return 0
		}))
	}
	for _, state := range []string{"used", "reserved", "limit"} {
		prometheus.MustRegister(prometheus.NewGaugeFunc(prometheus.GaugeOpts{
			Name: "buildbarn_site_hot_bytes", Help: "Local hot tier bytes by state.",
			ConstLabels: prometheus.Labels{"state": state},
		}, func() float64 {
			s := h.Stats()
			switch state {
			case "used":
				return float64(s.Used)
			case "reserved":
				return float64(s.Reserved)
			default:
				return float64(s.Limit)
			}
		}))
	}
	prometheus.MustRegister(prometheus.NewGaugeFunc(prometheus.GaugeOpts{
		Name: "buildbarn_site_hot_objects", Help: "Published local hot objects.",
	}, func() float64 { return float64(h.Stats().Objects) }))
}

func observeTransfer(e offload.Event) {
	label := "hot_" + e.Kind
	switch e.Kind {
	case "checkpoint", "retry", "pack", "stream":
		label = "cold_" + e.Kind
	}
	events.WithLabelValues(label).Add(float64(e.Count))
	switch e.Kind {
	case "put", "replay":
		hotTraffic.WithLabelValues(e.Kind).Add(float64(e.Bytes))
	case "pack", "stream":
		hotTraffic.WithLabelValues("offload").Add(float64(e.Bytes))
	case "retry":
		log.Printf("site offload retry with unconfirmed NVMe copies retained: %v", e.Err)
	}
}
func (h *hotPool) contains(d digest.Digest) bool {
	return h != nil && eligible(d) && h.Contains(offload.Key(id(d)))
}
func (h *hotPool) put(ctx context.Context, d digest.Digest, b buffer.Buffer) error {
	err := buffer.VerifyCASUpload(d, b, func(r io.Reader) error {
		return h.Put(ctx, offload.Key(id(d)), r)
	})
	switch {
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return status.FromContextError(err).Err()
	case errors.Is(err, offload.ErrBusy):
		events.WithLabelValues("hot_busy").Inc()
		return status.Error(codes.ResourceExhausted, "NVMe hot tier busy")
	case errors.Is(err, offload.ErrClosed):
		return status.Error(codes.Unavailable, "NVMe hot tier closed")
	case errors.Is(err, verify.ErrDigest), errors.Is(err, verify.ErrSize), errors.Is(err, offload.ErrInvalid):
		return status.Error(codes.InvalidArgument, err.Error())
	}
	return err
}
func (h *hotPool) replay(ctx context.Context, d digest.Digest, b buffer.Buffer, done buffer.DataIntegrityCallback) buffer.Buffer {
	if h == nil || d.GetSizeBytes() > h.block {
		return buffer.ObserveCASRead(d, b, done)
	}
	return buffer.ReplayCASRead(d, b, func(r io.ReadCloser) (io.ReadCloser, func(bool)) {
		return h.ReplayForVerification(ctx, offload.Key(id(d)), r)
	}, done)
}

// siteCold binds the SDK durability contract to this site's ownership,
// flat block allocator, persistent hash table and epoch barrier.
type siteCold struct{ s *store }

func (c siteCold) Contains(ctx context.Context, k offload.Key) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	d, err := item(k).digest()
	if err != nil {
		return false, err
	}
	return c.s.index.OffloadPresent(d)
}

var _ offload.BatchLookup = siteCold{}

func (c siteCold) ContainsMany(ctx context.Context, keys []offload.Key) ([]bool, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var ds [offload.MaxBatchKeys]digest.Digest
	if len(keys) > len(ds) {
		return nil, offload.ErrInvalid
	}
	for i, k := range keys {
		d, err := item(k).digest()
		if err != nil {
			return nil, err
		}
		ds[i] = d
	}
	coldWindows.Observe(float64(len(keys)))
	return c.s.index.OffloadPresentMany(ctx, ds[:len(keys)])
}

func (c siteCold) PutPack(ctx context.Context, keys []offload.Key, data []byte) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	ds := make([]digest.Digest, len(keys))
	for i, k := range keys {
		d, err := item(k).digest()
		if err != nil {
			return err
		}
		ds[i] = d
	}
	return c.s.index.PutPack(ds, data)
}
func (c siteCold) PutStream(ctx context.Context, k offload.Key, r io.Reader) error {
	d, err := item(k).digest()
	if err != nil {
		return err
	}
	return c.s.BlobAccess.Put(ctx, d, buffer.NewCASBufferFromReader(d, io.NopCloser(r), buffer.BackendProvided(func(bool) {})))
}
func (c siteCold) Checkpoint(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return c.s.hot.checkpoint()
}
func (s *store) offloadLoop(ctx context.Context) {
	if err := s.hot.Run(ctx, siteCold{s}); err != nil && ctx.Err() == nil {
		log.Printf("site offload stopped: %v", err)
	}
}

// Probe the resident pool, shared ownership and the persistent index in
// bounded windows. Presence checks never count as S3 popularity samples.
func (s *store) findInTiers(ctx context.Context, ds digest.Set) (digest.Set, error) {
	missing, urgent := digest.NewSetBuilder(), digest.NewSetBuilder()
	var keys [offload.MaxBatchKeys]offload.Key
	var hits [offload.MaxBatchKeys]bool
	var hotHits int
	for rest := ds.Items(); len(rest) > 0; {
		if err := ctx.Err(); err != nil {
			return digest.EmptySet, status.FromContextError(err).Err()
		}
		n := min(len(rest), len(keys))
		for i, d := range rest[:n] {
			keys[i] = offload.Key{}
			if eligible(d) {
				keys[i] = offload.Key(id(d))
			}
		}
		if s.index.RefreshEnabled() {
			s.hot.TouchMany(keys[:n], hits[:n])
		} else {
			for i, k := range keys[:n] {
				hits[i] = s.hot.Contains(k)
			}
		}
		windowHits := 0
		for _, hit := range hits[:n] {
			if hit {
				windowHits++
			}
		}
		hotHits += windowHits
		if windowHits < n {
			if err := s.index.ScanWindow(rest[:n], hits[:n], missing, urgent); err != nil {
				return digest.EmptySet, err
			}
		}
		rest = rest[n:]
	}
	events.WithLabelValues("hot_lookup").Add(float64(hotHits))
	if urgent.Length() > 0 {
		if err := ctx.Err(); err != nil {
			return digest.EmptySet, status.FromContextError(err).Err()
		}
		stale, err := s.index.RefreshUrgent(ctx, urgent.Build())
		if err != nil {
			return digest.EmptySet, err
		}
		for _, d := range stale.Items() {
			missing.Add(d)
		}
	}
	return missing.Build(), nil
}
