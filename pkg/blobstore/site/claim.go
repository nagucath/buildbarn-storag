package site

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"time"

	"github.com/buildbarn/bb-storage/pkg/digest"
	bolt "go.etcd.io/bbolt"
)

var claims = []byte("claims")

type admission struct {
	Item    item
	Ticket  []byte
	Release bool
}

func newAdmission(d digest.Digest) admission {
	a := admission{Item: id(d), Ticket: make([]byte, 16)}
	rand.Read(a.Ticket)
	return a
}

// Only the holder of this specific lease may relinquish it. An old upload
// finishing after a timeout cannot release a newer owner's reservation.
func (l *ledger) decide(a admission, now time.Time) (bool, error) {
	d, err := a.Item.digest()
	if err != nil || len(a.Ticket) != 16 {
		return false, errors.New("invalid admission")
	}
	var granted bool
	k := encode(d)
	e := l.db.Update(func(t *bolt.Tx) error {
		b, e := t.CreateBucketIfNotExists(claims)
		if e != nil {
			return e
		}
		old := b.Get(k)
		if a.Release {
			if len(old) == 24 && bytes.Equal(old[8:], a.Ticket) {
				return b.Delete(k)
			}
			return nil
		}
		if t.Bucket(objects).Get(k) != nil || t.Bucket(incoming).Get(k) != nil {
			return nil
		}
		if len(old) >= 8 && count(old[:8]) > uint64(now.Unix()) {
			return nil
		}
		granted = true
		// Upper bound for one PUT, verification GET and clock slack, if the
		// uploader crashes. Ordinary failures release the reservation directly.
		return b.Put(k, append(number(uint64(now.Add(125*time.Minute).Unix())), a.Ticket...))
	})
	return (granted || a.Release) && e == nil, e
}
func (s *store) claim(w http.ResponseWriter, r *http.Request) {
	raw, err := io.ReadAll(io.LimitReader(r.Body, 257))
	var a admission
	if err != nil || len(raw) > 256 || json.Unmarshal(raw, &a) != nil || len(a.Ticket) != 16 {
		http.Error(w, "invalid request", 400)
		return
	}
	if _, e := a.Item.digest(); e != nil {
		http.Error(w, "invalid digest", 400)
		return
	}
	ok, e := s.book.decide(a, time.Now())
	if e != nil {
		http.Error(w, "metadata unavailable", 503)
		return
	}
	if !ok {
		w.WriteHeader(http.StatusConflict)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}
func (s *store) reserve(ctx context.Context, a admission) (bool, error) {
	if s.link == nil || s.link.client == nil {
		return s.book.decide(a, time.Now())
	}
	b, e := json.Marshal(a)
	if e != nil {
		return false, e
	}
	req, e := http.NewRequestWithContext(ctx, http.MethodPost, s.link.url+"/reserve", bytes.NewReader(b))
	if e != nil {
		return false, e
	}
	res, e := s.link.client.Do(req)
	if e != nil {
		return false, e
	}
	defer res.Body.Close()
	switch res.StatusCode {
	case http.StatusNoContent:
		return true, nil
	case http.StatusConflict:
		return false, nil
	default:
		return false, errors.New("admission unavailable")
	}
}
