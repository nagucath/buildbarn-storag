package grpcservers

import (
	"context"
	"os"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"google.golang.org/genproto/googleapis/bytestream"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Limit uploads before Recv allocates the first message, before a decoder
// is acquired, and before a forwarding RPC can occupy a backend stream.
// All listeners in a process share the same budget. Reads and control RPCs
// are independent. The owner's remaining 32 SDK slots serve batch PUTs.
var (
	ownerWrites = sync.OnceValue(func() *writeGate {
		return newWriteGate(96, 4096, prometheus.WrapRegistererWith(prometheus.Labels{"role": "storage"}, prometheus.DefaultRegisterer))
	})
	frontendWrites = sync.OnceValue(func() *writeGate {
		return newWriteGate(64, 4096, prometheus.WrapRegistererWith(prometheus.Labels{"role": "frontend"}, prometheus.DefaultRegisterer))
	})
)

type writeGate struct {
	active, waiting chan struct{}
	waitTime        *prometheus.HistogramVec
}

func newWriteGate(active, waiting int, registry prometheus.Registerer) *writeGate {
	g := &writeGate{
		active: make(chan struct{}, active), waiting: make(chan struct{}, waiting),
		waitTime: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "buildbarn_site_write_wait_seconds",
			Help:    "Time queued before the initial ByteStream write message, excluding uncontended uploads.",
			Buckets: prometheus.ExponentialBuckets(.0005, 2, 17),
		}, []string{"result"}),
	}
	registry.MustRegister(g.waitTime)
	for state, slots := range map[string]chan struct{}{"active": g.active, "waiting": g.waiting} {
		registry.MustRegister(prometheus.NewGaugeFunc(prometheus.GaugeOpts{
			Name: "buildbarn_site_write_streams", Help: "ByteStream uploads by admission state.",
			ConstLabels: prometheus.Labels{"state": state},
		}, func() float64 { return float64(len(slots)) }))
	}
	return g
}

type siteWriteServer struct {
	bytestream.ByteStreamServer
	gate *writeGate
}

func limitSiteWrites(server bytestream.ByteStreamServer) bytestream.ByteStreamServer {
	switch {
	case os.Getenv("BUILDBARN_SITE_BATCH_PUT") == "1":
		return &siteWriteServer{server, ownerWrites()}
	case os.Getenv("BUILDBARN_SITE_BATCH_FRONTEND") == "1":
		return &siteWriteServer{server, frontendWrites()}
	default:
		return server
	}
}

func (s *siteWriteServer) Write(stream bytestream.ByteStream_WriteServer) error {
	ctx := stream.Context()
	if err := ctx.Err(); err != nil {
		return status.FromContextError(err).Err()
	}
	select {
	case s.gate.active <- struct{}{}:
	default:
		if err := s.gate.wait(ctx); err != nil {
			return err
		}
	}
	defer func() { <-s.gate.active }()
	if err := ctx.Err(); err != nil {
		return status.FromContextError(err).Err()
	}
	return s.ByteStreamServer.Write(stream)
}

func (g *writeGate) wait(ctx context.Context) error {
	select {
	case g.waiting <- struct{}{}:
		defer func() { <-g.waiting }()
	default:
		g.waitTime.WithLabelValues("full").Observe(0)
		return status.Error(codes.ResourceExhausted, "ByteStream upload queue full")
	}
	start := time.Now()
	timer := time.NewTimer(30 * time.Second)
	defer timer.Stop()
	select {
	case g.active <- struct{}{}:
		g.waitTime.WithLabelValues("admitted").Observe(time.Since(start).Seconds())
		return nil
	case <-ctx.Done():
		g.waitTime.WithLabelValues("canceled").Observe(time.Since(start).Seconds())
		return status.FromContextError(ctx.Err()).Err()
	case <-timer.C:
		g.waitTime.WithLabelValues("timeout").Observe(time.Since(start).Seconds())
		if err := ctx.Err(); err != nil {
			return status.FromContextError(err).Err()
		}
		return status.Error(codes.ResourceExhausted, "ByteStream upload queue timeout")
	}
}
