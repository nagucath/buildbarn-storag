// Package site integrates placement into the sole owner of a flat local CAS.
// No request is forwarded to a peer. State exchange is metadata only.
package site

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log"
	"os"
	"path/filepath"
	"sync"
	"time"

	remote "github.com/bazelbuild/remote-apis/build/bazel/remote/execution/v2"
	"github.com/buildbarn/bb-storage/pkg/blobstore"
	"github.com/buildbarn/bb-storage/pkg/blobstore/buffer"
	"github.com/buildbarn/bb-storage/pkg/blobstore/local"
	"github.com/buildbarn/bb-storage/pkg/blobstore/slicing"
	"github.com/buildbarn/bb-storage/pkg/digest"
	"github.com/buildbarn/bb-storage/pkg/program"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/wignerStan/infra/go/storage/offload"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type config struct {
	Ledger          string
	ReadCache       string
	ReadBytes       int64
	HotDirectory    string
	HotBytes        int64
	HotObjects      int
	DeferredRefresh bool
	MemoryBytes     int64
	WindowSeconds   int
	Uploaders       int
	S3              S3
	Peer            *Peer
}

var events = prometheus.NewCounterVec(prometheus.CounterOpts{Name: "buildbarn_site_events_total", Help: "Placement operations by result."}, []string{"result"})
var lastExchange = prometheus.NewGauge(prometheus.GaugeOpts{Name: "buildbarn_site_exchange_timestamp_seconds", Help: "Most recent accepted placement metadata."})
var register sync.Once

type store struct {
	blobstore.BlobAccess
	index *local.SiteIndex
	cloud objectStore
	files *readCache
	ram   *memory
	link  *transport
	book  *ledger
	heat  *heat
	hot   *hotPool
}

func Open(group program.Group, base blobstore.BlobAccess, path string, syncer *local.PeriodicSyncer) (blobstore.BlobAccess, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var cfg config
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&cfg); err != nil {
		return nil, err
	}
	if dec.Decode(new(any)) != io.EOF || cfg.MemoryBytes > 0 && cfg.ReadBytes > 0 || cfg.MemoryBytes < 0 || cfg.MemoryBytes > 512<<20 || !filepath.IsAbs(cfg.Ledger) || cfg.Uploaders < 1 || cfg.Uploaders > 4 || cfg.WindowSeconds < 1 || cfg.WindowSeconds > 3600 {
		return nil, errors.New("invalid site cache settings")
	}
	index, err := local.NewSiteIndex(base)
	if err != nil {
		return nil, err
	}
	g, err := newGateway(cfg.S3)
	if err != nil {
		return nil, err
	}
	files, err := cacheDir(cfg.ReadCache, cfg.ReadBytes)
	if err != nil {
		return nil, err
	}
	book, err := openLedger(cfg.Ledger, index.SetShared)
	if err != nil {
		return nil, err
	}
	var link *transport
	if cfg.Peer != nil {
		link, err = peer(*cfg.Peer)
		if err != nil {
			book.db.Close()
			return nil, err
		}
	}
	s := &store{BlobAccess: base, index: index, cloud: g, files: files, ram: newMemory(cfg.MemoryBytes), link: link, book: book, heat: newHeat(time.Duration(cfg.WindowSeconds) * time.Second)}
	if cfg.HotDirectory != "" || cfg.HotBytes != 0 || cfg.HotObjects != 0 || cfg.DeferredRefresh {
		block, err := index.OffloadLimit(syncer)
		if err != nil {
			book.db.Close()
			return nil, err
		}
		if cfg.HotDirectory == filepath.Clean(cfg.ReadCache) || cfg.HotBytes < block {
			book.db.Close()
			return nil, errors.New("hot tier must have a private directory and fit a full CAS block")
		}
		s.hot, err = openHotPool(cfg.HotDirectory, cfg.HotBytes, block, cfg.HotObjects, func() error {
			index.WakeRefresh()
			return index.Checkpoint(syncer)
		})
		if err != nil {
			book.db.Close()
			return nil, err
		}
		if cfg.DeferredRefresh {
			index.EnableRefresh(s.hot.contains)
		}
	}
	register.Do(func() {
		prometheus.MustRegister(events, lastExchange)
		registerHot(s.hot)
		if cfg.DeferredRefresh {
			index.RegisterRefresh()
		}
	})
	group.Go(func(ctx context.Context, _, _ program.Group) error {
		ctx, cancel := context.WithCancel(ctx)
		var wg sync.WaitGroup
		defer func() {
			cancel()
			wg.Wait()
			if s.hot != nil {
				if err := s.hot.Close(context.Background()); err != nil {
					log.Printf("close NVMe pool: %v", err)
				}
			}
			book.db.Close()
			g.client.CloseIdleConnections()
		}()
		for range cfg.Uploaders {
			wg.Go(func() { s.upload(ctx) })
		}
		wg.Go(func() { s.importLoop(ctx) })
		if s.hot != nil {
			wg.Go(func() { s.offloadLoop(ctx) })
			if cfg.DeferredRefresh {
				wg.Go(func() { index.RunRefresh(ctx) })
			}
		}
		if link != nil {
			return s.syncLoop(ctx, link)
		}
		<-ctx.Done()
		return nil
	})
	log.Printf("site CAS ready: S3 %s, NVMe hot %d bytes, shared read cache %d bytes, %d uploaders", cfg.S3.Host, cfg.HotBytes, cfg.ReadBytes, cfg.Uploaders)
	return s, nil
}
func eligible(d digest.Digest) bool {
	return d.GetSizeBytes() > 0 && d.GetDigestFunction().GetEnumValue() == remote.DigestFunction_SHA256
}
func (s *store) Get(ctx context.Context, d digest.Digest) buffer.Buffer {
	if !eligible(d) {
		return s.BlobAccess.Get(ctx, d)
	}
	if b := s.hotRead(ctx, d, true); b != nil {
		return b
	}
	return s.getLower(ctx, d)
}
func (s *store) hotRead(ctx context.Context, d digest.Digest, count bool) buffer.Buffer {
	if s.hot == nil {
		return nil
	}
	f, err := s.hot.OpenForVerification(ctx, offload.Key(id(d)), count)
	if err != nil {
		return buffer.NewBufferFromError(status.Errorf(codes.Unavailable, "open NVMe CAS: %v", err))
	}
	if f == nil {
		return nil
	}
	b := buffer.NewCASBufferFromReader(d, f, buffer.BackendProvided(func(ok bool) {
		if !ok {
			if err := f.Reject(); err != nil {
				log.Printf("discard corrupt NVMe object: %v", err)
			}
			return
		}
		if count {
			events.WithLabelValues("hot_read").Inc()
			hotTraffic.WithLabelValues("read").Add(float64(d.GetSizeBytes()))
			if !s.index.Shared(d) {
				s.heat.seen(d, scope(ctx, d), false, time.Now())
			}
		}
	}))
	return buffer.WithErrorHandler(b, &retryHot{s: s, ctx: ctx, d: d})
}

type retryHot struct {
	s       *store
	ctx     context.Context
	d       digest.Digest
	retried bool
}

func (r *retryHot) Done() {}
func (r *retryHot) OnError(err error) (buffer.Buffer, error) {
	if r.retried || r.ctx.Err() != nil || status.Code(err) == codes.InvalidArgument {
		return nil, err
	}
	r.retried = true
	events.WithLabelValues("hot_retry").Inc()
	return r.s.getLower(r.ctx, r.d), nil
}
func (s *store) getLower(ctx context.Context, d digest.Digest) buffer.Buffer {
	if !s.index.Shared(d) {
		b := s.index.ReadForReplay(ctx, d)
		if _, err := b.GetSizeBytes(); err == nil {
			project := scope(ctx, d)
			return s.hot.replay(ctx, d, b, func(ok bool) {
				if ok {
					events.WithLabelValues("local_read").Inc()
					s.heat.seen(d, project, false, time.Now())
				}
			})
		}
		if !s.index.Shared(d) {
			return b
		}
		b.Discard()
	}
	name := d.GetHashString()
	file, f, err := s.files.lookup(ctx, d)
	if err != nil {
		return buffer.NewBufferFromError(status.FromContextError(err).Err())
	}
	if file != nil {
		cached := buffer.NewCASBufferFromReader(d, file, buffer.BackendProvided(func(ok bool) {
			if ok {
				events.WithLabelValues("nvme_read").Inc()
			} else {
				s.files.invalidate(name)
			}
		}))
		return buffer.WithErrorHandler(cached, &retryFile{s: s, ctx: ctx, d: d})
	}
	return s.readShared(ctx, d, f)
}
func (s *store) readShared(ctx context.Context, d digest.Digest, f *fill) buffer.Buffer {
	cached, mem := s.ram.lookup(ctx, d)
	if cached != nil {
		return cached
	}
	r, e := s.cloud.get(ctx, d)
	if e != nil {
		mem.finish(false)
		f.finish(false)
		if status.Code(e) == codes.NotFound {
			if err := s.book.forget(d, s.index.SetShared); err != nil {
				return buffer.NewBufferFromError(err)
			}
			events.WithLabelValues("shared_missing").Inc()
		} else {
			events.WithLabelValues("shared_error").Inc()
		}
		return buffer.NewBufferFromError(e)
	}
	if mem != nil {
		mem.ReadCloser = r
		r = mem
	}
	f.ReadCloser = r
	return buffer.NewCASBufferFromReader(d, f, buffer.BackendProvided(func(ok bool) {
		f.finish(ok)
		mem.finish(ok)
		if ok {
			events.WithLabelValues("s3_read").Inc()
		} else {
			events.WithLabelValues("shared_corrupt").Inc()
		}
	}))
}
func (s *store) GetFromComposite(ctx context.Context, p, c digest.Digest, slicer slicing.BlobSlicer) buffer.Buffer {
	if s.hot.contains(p) {
		b, _ := slicer.Slice(s.Get(ctx, p), c)
		return b
	}
	if !s.index.Shared(p) {
		b := s.BlobAccess.GetFromComposite(ctx, p, c, slicer)
		if _, err := b.GetSizeBytes(); err == nil || !s.index.Shared(p) {
			return b
		}
		b.Discard()
	}
	b, _ := slicer.Slice(s.Get(ctx, p), c)
	return b
}
func (s *store) Put(ctx context.Context, d digest.Digest, b buffer.Buffer) error {
	if eligible(d) && s.index.Shared(d) {
		// Validate duplicate uploads, but never rematerialize a shared shard on HDD.
		return b.IntoWriter(io.Discard)
	}
	if s.hot != nil && eligible(d) && d.GetSizeBytes() <= s.hot.block {
		return s.hot.put(ctx, d, b)
	}
	return s.BlobAccess.Put(ctx, d, b)
}
func (s *store) FindMissing(ctx context.Context, ds digest.Set) (digest.Set, error) {
	var missing digest.Set
	var e error
	if s.hot == nil {
		missing, e = s.BlobAccess.FindMissing(ctx, ds)
	} else {
		missing, e = s.findInTiers(ctx, ds)
	}
	// Recheck misses to cover concurrent promotion and publication.
	if e != nil || missing.Empty() {
		return missing, e
	}
	out := digest.NewSetBuilder()
	for _, d := range missing.Items() {
		if !s.index.Shared(d) && !s.hot.contains(d) {
			out.Add(d)
		}
	}
	return out.Build(), nil
}

// Retry at most once, using the authoritative shared shard. The upstream
// error handler retries only methods that can safely resume. A streaming
// checksum error discards the bad file for the next request.
type retryFile struct {
	s       *store
	ctx     context.Context
	d       digest.Digest
	retried bool
}

func (r *retryFile) Done() {}
func (r *retryFile) OnError(err error) (buffer.Buffer, error) {
	if r.retried || r.ctx.Err() != nil || status.Code(err) == codes.InvalidArgument {
		return nil, err
	}
	r.retried = true
	r.s.files.invalidate(r.d.GetHashString())
	events.WithLabelValues("nvme_retry").Inc()
	return r.s.readShared(r.ctx, r.d, r.s.files.begin(r.d, nil)), nil
}
