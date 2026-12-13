package site

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/netip"
	"os"
	"regexp"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/aws/signer/v4"
	"github.com/buildbarn/bb-storage/pkg/digest"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type S3 struct {
	Host, Dial, Bucket, Region, AccessKey, SecretFile, CA string
}
type objectStore interface {
	get(context.Context, digest.Digest) (io.ReadCloser, error)
	put(context.Context, digest.Digest, io.ReadCloser) error
}
type gateway struct {
	endpoint, region string
	client           *http.Client
	signer           *v4.Signer
	creds            aws.Credentials
}

func trust(path string) (*x509.CertPool, error) {
	if path == "" {
		return nil, nil
	}
	p := x509.NewCertPool()
	pem, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	if !p.AppendCertsFromPEM(pem) {
		return nil, errors.New("invalid CA certificate")
	}
	return p, nil
}

func dial(address string) (func(context.Context, string, string) (net.Conn, error), error) {
	ap, e := netip.ParseAddrPort(address)
	if e != nil || ap.Port() == 0 || !(ap.Addr().IsPrivate() || ap.Addr().IsLoopback()) {
		return nil, errors.New("expected private IP and port")
	}
	d := net.Dialer{Timeout: 4 * time.Second, KeepAlive: 30 * time.Second}
	return func(ctx context.Context, network, _ string) (net.Conn, error) {
		return d.DialContext(ctx, network, ap.String())
	}, nil
}

func newGateway(s S3) (*gateway, error) {
	if !regexp.MustCompile("^[a-z0-9][a-z0-9.-]+[a-z0-9]$").MatchString(s.Host) || strings.Contains(s.Host, "..") ||
		!regexp.MustCompile("^buildbarn-[a-z0-9-]{1,52}$").MatchString(s.Bucket) || s.Region == "" || s.AccessKey == "" || strings.ContainsAny(s.AccessKey+s.Region, "/ \r\n\t") {
		return nil, errors.New("invalid S3 binding")
	}
	key, e := os.ReadFile(s.SecretFile)
	if e != nil {
		return nil, e
	}
	if len(key) < 32 || len(key) > 4096 || strings.TrimSpace(string(key)) != string(key) {
		return nil, errors.New("invalid S3 key")
	}
	pool, e := trust(s.CA)
	if e != nil {
		return nil, e
	}
	connect, e := dial(s.Dial)
	if e != nil {
		return nil, e
	}
	t := &http.Transport{TLSClientConfig: &tls.Config{ServerName: s.Host, RootCAs: pool, MinVersion: tls.VersionTLS12}, DialContext: connect,
		TLSHandshakeTimeout: 5 * time.Second, ResponseHeaderTimeout: 55 * time.Second, IdleConnTimeout: 90 * time.Second, MaxIdleConnsPerHost: 12, MaxConnsPerHost: 16, DisableCompression: true}
	return &gateway{endpoint: "https://" + s.Host + "/" + s.Bucket + "/cas/", region: s.Region, signer: v4.NewSigner(),
		client: &http.Client{Transport: t, Timeout: time.Hour, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }},
		creds:  aws.Credentials{AccessKeyID: s.AccessKey, SecretAccessKey: string(key)}}, nil
}

func (g *gateway) request(ctx context.Context, method string, d digest.Digest, body io.ReadCloser) (*http.Response, error) {
	r, err := http.NewRequestWithContext(ctx, method, g.endpoint+d.GetHashString(), body)
	if err != nil {
		if body != nil {
			body.Close()
		}
		return nil, err
	}
	hash := fmt.Sprintf("%x", sha256.Sum256(nil))
	if body != nil {
		hash = d.GetHashString()
		r.ContentLength = d.GetSizeBytes()
		r.Header.Set("Content-Type", "application/octet-stream")
	}
	r.Header.Set("X-Amz-Content-Sha256", hash)
	if err = g.signer.SignHTTP(ctx, g.creds, r, hash, "s3", g.region, time.Now()); err != nil {
		if body != nil {
			body.Close()
		}
		return nil, err
	}
	return g.client.Do(r)
}
func (g *gateway) get(ctx context.Context, d digest.Digest) (io.ReadCloser, error) {
	res, err := g.request(ctx, http.MethodGet, d, nil)
	if err != nil {
		return nil, status.Error(codes.Unavailable, "S3 read unavailable")
	}
	if res.StatusCode != http.StatusOK {
		res.Body.Close()
		if res.StatusCode == http.StatusNotFound {
			return nil, status.Error(codes.NotFound, "S3 object absent")
		}
		return nil, status.Errorf(codes.Unavailable, "S3 read status %d", res.StatusCode)
	}
	if res.ContentLength != d.GetSizeBytes() {
		res.Body.Close()
		return nil, status.Error(codes.DataLoss, "S3 object length mismatch")
	}
	return res.Body, nil
}
func (g *gateway) put(ctx context.Context, d digest.Digest, body io.ReadCloser) error {
	res, e := g.request(ctx, http.MethodPut, d, body)
	if e != nil {
		return e
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return fmt.Errorf("S3 PUT status %d", res.StatusCode)
	}
	_, e = io.Copy(io.Discard, io.LimitReader(res.Body, 4096))
	return e
}
