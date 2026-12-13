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
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type config struct {
	Ledger        string
	ReadCache     string
	ReadBytes     int64
	MemoryBytes   int64
	WindowSeconds int
	Uploaders     int
	S3            S3
	Peer          *Peer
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
}

func Open(group program.Group, base blobstore.BlobAccess, path string) (blobstore.BlobAccess, error) {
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
	register.Do(func() { prometheus.MustRegister(events, lastExchange) })
	group.Go(func(ctx context.Context, _, _ program.Group) error {
		ctx, cancel := context.WithCancel(ctx)
		var wg sync.WaitGroup
		defer func() { cancel(); wg.Wait(); book.db.Close(); g.client.CloseIdleConnections() }()
		for range cfg.Uploaders {
			wg.Go(func() { s.upload(ctx) })
		}
		wg.Go(func() { s.importLoop(ctx) })
		if link != nil {
			return s.syncLoop(ctx, link)
		}
		<-ctx.Done()
		return nil
	})
	log.Printf("site CAS ready: S3 %s, NVMe cache %d bytes, %d uploaders", cfg.S3.Host, cfg.ReadBytes, cfg.Uploaders)
	return s, nil
}
func eligible(d digest.Digest) bool {
	return d.GetSizeBytes() > 0 && d.GetDigestFunction().GetEnumValue() == remote.DigestFunction_SHA256
}
func (s *store) Get(ctx context.Context, d digest.Digest) buffer.Buffer {
	if !eligible(d) {
		return s.BlobAccess.Get(ctx, d)
	}
	if !s.index.Shared(d) {
		b := s.BlobAccess.Get(ctx, d)
		if _, err := b.GetSizeBytes(); err == nil {
			project := scope(ctx, d)
			return buffer.ObserveCASRead(d, b, func(ok bool) {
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
	return s.BlobAccess.Put(ctx, d, b)
}
func (s *store) FindMissing(ctx context.Context, ds digest.Set) (digest.Set, error) {
	// No cloud probe on the lookup path. Filter the *actual* local misses
	// last, including keys promoted during a concurrent block rotation.
	missing, e := s.BlobAccess.FindMissing(ctx, ds)
	if e != nil || missing.Empty() {
		return missing, e
	}
	out := digest.NewSetBuilder()
	for _, d := range missing.Items() {
		if !s.index.Shared(d) {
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
