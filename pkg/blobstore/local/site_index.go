package local

import (
	"context"
	"errors"

	"github.com/buildbarn/bb-storage/pkg/blobstore"
	"github.com/buildbarn/bb-storage/pkg/blobstore/buffer"
	"github.com/buildbarn/bb-storage/pkg/digest"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// SiteIndex shares the original CAS lock. Only this storage process may
// invalidate entries in its own key-location map.
type SiteIndex struct {
	store *flatBlobAccess
	table *hashingKeyLocationMap
	queue *refreshQueue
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

// OffloadPresent observes the two index states under one lock. A device
// failure must abort the batch even if the current key appears absent.
func (s *SiteIndex) OffloadPresent(d digest.Digest) (bool, error) {
	key := s.store.getKey(d)
	s.store.lock.RLock()
	defer s.store.lock.RUnlock()
	return s.offloadPresentLocked(key, d.GetSizeBytes())
}

// OffloadPresentMany holds a single read lock for a bounded window of index
// lookups. Compute keys before locking. Never return a partial confirmation
// if the device fails or the offload is canceled.
func (s *SiteIndex) OffloadPresentMany(ctx context.Context, ds []digest.Digest) ([]bool, error) {
	var keys [128]Key
	if len(ds) > len(keys) {
		return nil, errors.New("invalid offload window")
	}
	for i, d := range ds {
		keys[i] = s.store.getKey(d)
	}
	hits := make([]bool, len(ds))
	s.store.lock.RLock()
	defer s.store.lock.RUnlock()
	for i, d := range ds {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		ok, err := s.offloadPresentLocked(keys[i], d.GetSizeBytes())
		if err != nil {
			return nil, err
		}
		hits[i] = ok
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return hits, nil
}

func (s *SiteIndex) offloadPresentLocked(key Key, size int64) (bool, error) {
	if _, ok := s.table.retired[key]; ok {
		return true, nil
	}
	loc, err := s.table.Get(key)
	// Refresh a resident object into a new cold pack before retirement
	// when the existing copy has entered the oldest quarter of blocks.
	if err == nil && s.queue != nil {
		m := s.store.locationBlobMap.(*OldCurrentNewLocationBlobMap)
		if loc.BlockIndex < min(len(m.oldBlocks), max(1, m.desiredOldBlocksCount/4)) {
			return false, nil
		}
	}
	if status.Code(err) == codes.NotFound {
		return false, nil
	}
	return err == nil && loc.SizeBytes == size, err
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

// OffloadLimit checks that data, key records and the state file share the
// same synchronization domain. An in-memory backend cannot own evictions.
func (s *SiteIndex) OffloadLimit(ps *PeriodicSyncer) (int64, error) {
	m, ok := s.store.locationBlobMap.(*OldCurrentNewLocationBlobMap)
	if !ok || ps == nil || ps.sourceLock != s.store.lock {
		return 0, errors.New("offload requires the local CAS syncer")
	}
	bl, ok := m.blockList.(*PersistentBlockList)
	if !ok || ps.source != bl {
		return 0, errors.New("offload requires persistent blocks")
	}
	if _, ok := bl.blockAllocator.(*blockDeviceBackedBlockAllocator); !ok {
		return 0, errors.New("offload requires a persistent block device")
	}
	if _, ok := s.table.recordArray.(*blockDeviceBackedLocationRecordArray); !ok {
		return 0, errors.New("offload requires a persistent key index")
	}
	return m.blockSizeBytes, nil
}

// PutPack makes one contiguous allocation for a bounded set of individually
// validated CAS objects. As with GetFromComposite, each object has its own
// key and range. The pack has no key and needs no special read support.
func (s *SiteIndex) PutPack(ds []digest.Digest, data []byte) error {
	var total int64
	for _, d := range ds {
		if n := d.GetSizeBytes(); n <= 0 || n > int64(len(data))-total {
			return errors.New("invalid offload range")
		} else {
			total += n
		}
	}
	if total == 0 || total != int64(len(data)) {
		return errors.New("wrong offload pack size")
	}
	f := s.store
	f.lock.Lock()
	write, err := f.locationBlobMap.Put(total)
	f.lock.Unlock()
	if err != nil {
		return err
	}
	finalize := write(buffer.NewValidatedBufferFromByteSlice(data))
	f.lock.Lock()
	defer f.lock.Unlock()
	loc, err := finalize()
	if err != nil {
		return err
	}
	for _, d := range ds {
		loc.SizeBytes = d.GetSizeBytes()
		if err := s.table.Put(f.getKey(d), loc); err != nil {
			return err
		}
		loc.OffsetBytes += loc.SizeBytes
	}
	return nil
}

// Checkpoint must follow the final Put of an offload batch. A regular
// local Put is only an allocation, not a durability acknowledgement.
// Never race the periodic or shutdown epoch. Leave the NVMe copies in
// place if any of the three barriers fails.
func (s *SiteIndex) Checkpoint(ps *PeriodicSyncer) error {
	if _, err := s.OffloadLimit(ps); err != nil {
		return err
	}
	ps.checkpointLock.Lock()
	defer ps.checkpointLock.Unlock()
	ps.sourceLock.Lock()
	if ps.source.(*PersistentBlockList).closedForWriting {
		ps.sourceLock.Unlock()
		return errClosedForWriting
	}
	ps.source.NotifySyncStarting(false)
	ps.sourceLock.Unlock()
	if err := ps.dataSyncer(); err != nil {
		return err
	}
	if err := s.table.recordArray.(*blockDeviceBackedLocationRecordArray).device.Sync(); err != nil {
		return err
	}
	ps.sourceLock.Lock()
	ps.source.NotifySyncCompleted()
	ps.sourceLock.Unlock()
	return ps.writePersistentState()
}
