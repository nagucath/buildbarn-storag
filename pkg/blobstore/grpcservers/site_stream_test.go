package grpcservers

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"google.golang.org/genproto/googleapis/bytestream"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type uploadStream struct {
	bytestream.ByteStream_WriteServer
	ctx context.Context
}

func (s uploadStream) Context() context.Context { return s.ctx }

type uploadSink struct {
	bytestream.ByteStreamServer
	calls   atomic.Int32
	release chan struct{}
	err     error
}

func (s *uploadSink) Write(stream bytestream.ByteStream_WriteServer) error {
	s.calls.Add(1)
	select {
	case <-s.release:
		return s.err
	case <-stream.Context().Done():
		return status.FromContextError(stream.Context().Err()).Err()
	}
}

func TestSiteWriteAdmissionBurst(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sink := &uploadSink{release: make(chan struct{})}
		g := newWriteGate(64, 4096, prometheus.NewRegistry())
		s1, s2 := &siteWriteServer{sink, g}, &siteWriteServer{sink, g}
		const writes = 2131
		var group sync.WaitGroup
		for i := range writes {
			server := []*siteWriteServer{s1, s2}[i%2]
			group.Go(func() {
				if err := server.Write(uploadStream{ctx: t.Context()}); err != nil {
					t.Error(err)
				}
			})
		}
		synctest.Wait()
		if sink.calls.Load() != 64 || len(g.waiting) != writes-64 {
			t.Fatalf("forwarded %d, queued %d", sink.calls.Load(), len(g.waiting))
		}
		close(sink.release)
		group.Wait()
		if sink.calls.Load() != writes || len(g.active)+len(g.waiting) != 0 {
			t.Fatal("lost writes or leaked admission slots")
		}
		t.Logf("synthetic burst: %d uploads across two listeners, 64 forwarded before release, %d completed", writes, sink.calls.Load())
	})
}

func TestSiteWriteAdmissionLimits(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		want := errors.New("upstream failed")
		sink := &uploadSink{release: make(chan struct{}), err: want}
		g := newWriteGate(1, 1, prometheus.NewRegistry())
		s := &siteWriteServer{sink, g}
		g.active <- struct{}{}
		ctx, cancel := context.WithCancel(t.Context())
		result := make(chan error, 1)
		go func() { result <- s.Write(uploadStream{ctx: ctx}) }()
		synctest.Wait()
		if status.Code(s.Write(uploadStream{ctx: t.Context()})) != codes.ResourceExhausted {
			t.Fatal("unbounded queue")
		}
		cancel()
		if status.Code(<-result) != codes.Canceled {
			t.Fatal("queued cancellation lost")
		}
		deadline, stop := context.WithTimeout(t.Context(), time.Second)
		defer stop()
		if status.Code(s.Write(uploadStream{ctx: deadline})) != codes.DeadlineExceeded {
			t.Fatal("short client deadline lost")
		}
		start := time.Now()
		if status.Code(s.Write(uploadStream{ctx: t.Context()})) != codes.ResourceExhausted || time.Since(start) != 30*time.Second {
			t.Fatal("unbounded wait")
		}
		if sink.calls.Load() != 0 || len(g.waiting) != 0 {
			t.Fatal("rejected upload forwarded or leaked")
		}
		<-g.active
		close(sink.release)
		if err := s.Write(uploadStream{ctx: t.Context()}); err != want || len(g.active) != 0 {
			t.Fatal("lost backend error or leaked slot", err)
		}
	})
}

func TestSiteStreamOptIn(t *testing.T) {
	s := &uploadSink{}
	t.Setenv("BUILDBARN_SITE_BATCH_PUT", "")
	t.Setenv("BUILDBARN_SITE_BATCH_FRONTEND", "")
	if limitSiteWrites(s) != s {
		t.Fatal("changed a non-site server")
	}
	t.Setenv("BUILDBARN_SITE_BATCH_FRONTEND", "1")
	a, b := limitSiteWrites(s).(*siteWriteServer), limitSiteWrites(s).(*siteWriteServer)
	if a.gate != b.gate || cap(a.gate.active) != 64 {
		t.Fatal("independent frontend budgets")
	}
	t.Setenv("BUILDBARN_SITE_BATCH_FRONTEND", "")
	t.Setenv("BUILDBARN_SITE_BATCH_PUT", "1")
	if owner := limitSiteWrites(s).(*siteWriteServer); owner.gate == a.gate || cap(owner.gate.active) != 96 {
		t.Fatal("owner must have an independent budget")
	}
}
