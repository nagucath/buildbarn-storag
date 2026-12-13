package site

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	bolt "go.etcd.io/bbolt"
	"io"
	"log"
	"net"
	"net/http"
	"net/netip"
	"time"
)

// Exactly one site initiates a duplex, authenticated metadata exchange.
// The peer API has no blob, path, destination URL or deletion operation.
type Peer struct{ Listen, Allow, Dial, ServerName, CA, Cert, Key string }
type transport struct {
	listener net.Listener
	client   *http.Client
	url      string
}

func peer(cfg Peer) (*transport, error) {
	pool, e := trust(cfg.CA)
	if e != nil || pool == nil {
		return nil, errors.New("missing peer CA")
	}
	// Re-read the leaf pair on each handshake. The CA remains pinned
	// for this process. Short-lived file replacement races fail closed.
	load := func() (*tls.Certificate, error) {
		pair, err := tls.LoadX509KeyPair(cfg.Cert, cfg.Key)
		if err != nil {
			return nil, err
		}
		return &pair, nil
	}
	if _, e := load(); e != nil {
		return nil, e
	}
	c := &tls.Config{MinVersion: tls.VersionTLS13,
		GetCertificate:       func(*tls.ClientHelloInfo) (*tls.Certificate, error) { return load() },
		GetClientCertificate: func(*tls.CertificateRequestInfo) (*tls.Certificate, error) { return load() },
	}
	if cfg.Listen != "" && cfg.Dial == "" {
		addr, e := netip.ParseAddrPort(cfg.Listen)
		src, e2 := netip.ParseAddr(cfg.Allow)
		if e != nil || e2 != nil || !addr.Addr().IsPrivate() || !src.IsPrivate() {
			return nil, errors.New("invalid metadata listener")
		}
		l, e := net.ListenTCP("tcp4", net.TCPAddrFromAddrPort(addr))
		if e != nil {
			return nil, e
		}
		c.ClientCAs = pool
		c.ClientAuth = tls.RequireAndVerifyClientCert
		c.VerifyConnection = func(s tls.ConnectionState) error {
			for _, u := range s.PeerCertificates[0].URIs {
				if u.String() == "urn:buildbarn:hf:placement" {
					return nil
				}
			}
			return errors.New("not a placement peer")
		}
		return &transport{listener: tls.NewListener(&private{l, src}, c)}, nil
	}
	if cfg.Dial == "" || cfg.Listen != "" || cfg.ServerName != "hf-scheduler.internal" {
		return nil, errors.New("invalid placement peer")
	}
	connect, e := dial(cfg.Dial)
	if e != nil {
		return nil, e
	}
	c.RootCAs = pool
	c.ServerName = cfg.ServerName
	return &transport{url: "https://" + cfg.ServerName + "/v1/placement", client: &http.Client{
		Timeout: 8 * time.Second, Transport: &http.Transport{TLSClientConfig: c, DialContext: connect, MaxIdleConnsPerHost: 1, DisableCompression: true},
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}}, nil
}

type private struct {
	*net.TCPListener
	source netip.Addr
}

func (l *private) Accept() (net.Conn, error) {
	for {
		c, e := l.AcceptTCP()
		if e != nil {
			return nil, e
		}
		if c.RemoteAddr().(*net.TCPAddr).AddrPort().Addr().Unmap() == l.source {
			return c, nil
		}
		c.Close()
	}
}
func readDelta(r io.Reader) (delta, error) {
	var d delta
	b, err := io.ReadAll(io.LimitReader(r, 65537))
	if err != nil {
		return d, err
	}
	if len(b) > 65536 || json.Unmarshal(b, &d) != nil || len(d.Items) > pageSize || len(d.Hints) > pageSize {
		return d, errors.New("invalid placement message")
	}
	for _, i := range d.Hints {
		if _, err := i.digest(); err != nil {
			return d, err
		}
	}
	return d, nil
}
func (s *store) receive(d delta) error {
	if err := s.book.accept(d); err != nil {
		return err
	}
	for _, hint := range d.Hints {
		key, _ := hint.digest()
		if !s.index.Shared(key) {
			s.heat.seen(key, 0, true, time.Now())
		}
	}
	lastExchange.SetToCurrentTime()
	return nil
}
func (s *store) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodPost && r.URL.Path == "/v1/placement/reserve" && r.URL.RawQuery == "" {
		s.claim(w, r)
		return
	}
	if r.Method != http.MethodPost || r.URL.Path != "/v1/placement" || r.URL.RawQuery != "" {
		http.NotFound(w, r)
		return
	}
	in, err := readDelta(r.Body)
	if err != nil || s.receive(in) != nil {
		http.Error(w, "invalid placement message", 400)
		return
	}
	out, err := s.book.outgoing(in.Ack)
	if err != nil {
		http.Error(w, "invalid cursor", 409)
		return
	}
	out.Hints = s.heat.take()
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(out)
}

var peerAck = []byte("peer-ack")

func (s *store) exchange(ctx context.Context, t *transport) error {
	var ack uint64
	if err := s.book.db.View(func(tx *bolt.Tx) error {
		ack = count(tx.Bucket(state).Get(peerAck))
		return nil
	}); err != nil {
		return err
	}
	out, err := s.book.outgoing(ack)
	if err != nil {
		return err
	}
	out.Hints = s.heat.take()
	b, err := json.Marshal(out)
	if err != nil {
		return err
	}
	r, err := http.NewRequestWithContext(ctx, http.MethodPost, t.url, bytes.NewReader(b))
	if err != nil {
		return err
	}
	res, err := t.client.Do(r)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if res.StatusCode != 200 {
		return errors.New("placement exchange rejected")
	}
	in, err := readDelta(res.Body)
	if err != nil {
		return err
	}
	if err = s.receive(in); err != nil {
		return err
	}
	if in.Ack == ack {
		return nil
	}
	return s.book.db.Update(func(tx *bolt.Tx) error { return tx.Bucket(state).Put(peerAck, number(in.Ack)) })
}
func (s *store) syncLoop(ctx context.Context, t *transport) error {
	if t.listener != nil {
		server := &http.Server{Handler: s, ReadTimeout: 8 * time.Second, WriteTimeout: 8 * time.Second, IdleTimeout: time.Minute, MaxHeaderBytes: 4096}
		stop := context.AfterFunc(ctx, func() { server.Close() })
		defer stop()
		if err := server.Serve(t.listener); !errors.Is(err, http.ErrServerClosed) {
			return err
		}
		return nil
	}
	defer t.client.CloseIdleConnections()
	var last time.Time
	for ctx.Err() == nil {
		if e := s.exchange(ctx, t); e != nil && ctx.Err() == nil {
			events.WithLabelValues("peer_exchange_error").Inc()
			if time.Since(last) > time.Minute {
				log.Print("site metadata temporarily unavailable: ", e)
				last = time.Now()
			}
		}
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(5 * time.Second):
		}
	}
	return nil
}
