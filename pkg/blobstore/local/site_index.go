package local

import (
	"errors"
	"github.com/buildbarn/bb-storage/pkg/blobstore"
	"github.com/buildbarn/bb-storage/pkg/digest"
)

// SiteIndex shares the original CAS lock. Only this storage process may
// invalidate entries in its own key-location map.
type SiteIndex struct {
	store *flatBlobAccess
	table *hashingKeyLocationMap
}

func NewSiteIndex(base blobstore.BlobAccess) (*SiteIndex, error) {
	f, ok := base.(*flatBlobAccess)
	if !ok || f.digestKeyFormat != digest.KeyWithoutInstance {
		return nil, errors.New("site placement requires a flat, instance-independent CAS")
	}
	t, ok := f.keyLocationMap.(*hashingKeyLocationMap)
	if !ok || t.maximumGetAttempts == 0 || t.maximumGetAttempts >= 1<<31 {
		return nil, errors.New("unsupported site index")
	}
	f.lock.Lock()
	defer f.lock.Unlock()
	if t.retired != nil {
		return nil, errors.New("CAS already has a placement policy")
	}
	t.retired = make(map[Key]struct{})
	return &SiteIndex{store: f, table: t}, nil
}
func (s *SiteIndex) Shared(d digest.Digest) bool {
	key := s.store.getKey(d)
	s.store.lock.RLock()
	_, ok := s.table.retired[key]
	s.store.lock.RUnlock()
	return ok
}
func (s *SiteIndex) Local(d digest.Digest) bool {
	key := s.store.getKey(d)
	s.store.lock.RLock()
	_, err := s.table.Get(key)
	s.store.lock.RUnlock()
	return err == nil
}

// SetShared is called after committing ownership to durable storage.
// Never clear an occupied probe slot: the table uses open addressing.
// The tombstone keeps its original block reference, age and checksum
// until that block expires or a newer write displaces the record.
func (s *SiteIndex) SetShared(d digest.Digest, shared bool) error {
	key := s.store.getKey(d)
	s.store.lock.Lock()
	defer s.store.lock.Unlock()
	t := s.table
	if !shared {
		delete(t.retired, key)
		return nil
	}
	t.retired[key] = struct{}{}
	for probe := (LocationRecordKey{Key: key}); probe.Attempt < t.maximumGetAttempts; probe.Attempt++ {
		slot := t.getSlot(&probe)
		old, err := t.recordArray.Get(slot)
		if err == ErrLocationRecordInvalid {
			return nil
		}
		if err != nil {
			return err
		}
		if old.RecordKey == probe {
			old.RecordKey = LocationRecordKey{Attempt: t.maximumGetAttempts}
			if err := t.recordArray.Put(slot, old); err != nil {
				return err
			}
		}
	}
	return nil
}
