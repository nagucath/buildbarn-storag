package local

import (
	"context"
	"errors"
	"sort"
	"sync"
	"time"

	"github.com/buildbarn/bb-storage/pkg/blobstore/buffer"
	"github.com/buildbarn/bb-storage/pkg/blockdevice"
	"github.com/buildbarn/bb-storage/pkg/digest"
	"github.com/prometheus/client_golang/prometheus"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Deferred refresh is only installed on the persistent, flat CAS with a hot
// tier. All locations are hints. The regular index remains authoritative.
const (
	refreshKeys  = 65536
	refreshBatch = 512
	refreshBytes = 4 << 20
)

var refreshCounts = prometheus.NewCounterVec(prometheus.CounterOpts{
	Name: "buildbarn_site_refresh_total", Help: "Old block refresh decisions and completed transfers.",
}, []string{"result"})
var refreshLatency = prometheus.NewHistogramVec(prometheus.HistogramOpts{
	Name: "buildbarn_site_refresh_seconds", Help: "Elapsed time including queueing for a synchronous refresh or executing a background pack.",
	Buckets: prometheus.ExponentialBuckets(.00025, 2, 18),
}, []string{"path"})

type pendingKey struct {
	digest digest.Digest
	key    Key
	block  uint64
	offset int64
}
type pendingBlock struct {
	seen    map[Key]struct{}
	waiting []pendingKey
}
type refreshQueue struct {
	foreground chan struct{}
	hot        func(digest.Digest) bool
	mu         sync.Mutex
	byBlock    map[uint64]*pendingBlock
	size       int
	wake       chan struct{}
	active     bool
	target     uint64
}

// EnableRefresh is called before serving the first request. A fresh process
// starts with no speculative tasks. Restored block contents and index are
// never rewritten just because the service restarted.
func (s *SiteIndex) EnableRefresh(hot func(digest.Digest) bool) {
	s.queue = &refreshQueue{hot: hot, foreground: make(chan struct{}, 1), byBlock: make(map[uint64]*pendingBlock), wake: make(chan struct{}, 1)}
}
func (s *SiteIndex) RefreshEnabled() bool { return s.queue != nil }

func (s *SiteIndex) RegisterRefresh() {
	prometheus.MustRegister(refreshCounts, refreshLatency)
	prometheus.MustRegister(prometheus.NewGaugeFunc(prometheus.GaugeOpts{
		Name: "buildbarn_site_refresh_pending", Help: "Unique old objects tracked for deferred refresh.",
	}, func() float64 { return float64(s.PendingRefresh()) }))
}
func (s *SiteIndex) PendingRefresh() int {
	q := s.queue
	if q == nil {
		return 0
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.size
}

func (q *refreshQueue) signal(target uint64) {
	if !q.active || target > q.target {
		q.active = true
		q.target = target
	}
	select {
	case q.wake <- struct{}{}:
	default:
	}
}

// A lookup with no spare generation must finish refreshing synchronously.
// For the 16 old blocks on Incus, four are urgent and the next four are
// eligible for background packing. Distant hits stay metadata-only until
// rotation or queue pressure. Repeated hits do not create more work.
func (q *refreshQueue) remember(m *OldCurrentNewLocationBlobMap, d digest.Digest, k Key, loc Location) bool {
	urgent := max(1, m.desiredOldBlocksCount/4)
	if loc.BlockIndex < urgent || loc.SizeBytes <= 0 || loc.SizeBytes > min(int64(refreshBytes), m.blockSizeBytes) || loc.SizeBytes != d.GetSizeBytes() {
		return false
	}
	id := m.totalBlocksReleased + uint64(loc.BlockIndex)
	q.mu.Lock()
	defer q.mu.Unlock()
	items := q.byBlock[id]
	if items != nil {
		if _, ok := items.seen[k]; ok {
			refreshCounts.WithLabelValues("coalesced").Inc()
			return true
		}
	}
	if q.size >= refreshKeys {
		refreshCounts.WithLabelValues("overflow").Inc()
		return false
	}
	if items == nil {
		items = &pendingBlock{seen: make(map[Key]struct{})}
		q.byBlock[id] = items
	}
	// Keep only the canonical instance-independent digest. Do not retain
	// arbitrary client instance names in the queue.
	if d.GetInstanceName().String() != "" {
		d = digest.MustNewDigest("", d.GetDigestFunction().GetEnumValue(), d.GetHashString(), d.GetSizeBytes())
	}
	items.seen[k] = struct{}{}
	items.waiting = append(items.waiting, pendingKey{d, k, id, loc.OffsetBytes})
	q.size++
	refreshCounts.WithLabelValues("deferred").Inc()
	if q.size >= refreshKeys*3/4 {
		q.signal(m.totalBlocksReleased + uint64(len(m.oldBlocks)))
	} else if loc.BlockIndex < 2*urgent {
		q.signal(m.totalBlocksReleased + uint64(2*urgent-1))
	}
	return true
}

// ScanWindow examines an SDK-sized window. Never hold the pool mutex
// together with the flat storage lock or read object data during this scan.
func (s *SiteIndex) ScanWindow(ds []digest.Digest, hits []bool, missing, urgent digest.SetBuilder) error {
	var keys [128]Key
	if len(ds) > len(keys) || len(ds) != len(hits) {
		return errors.New("invalid presence window")
	}
	for i, d := range ds {
		if !hits[i] {
			keys[i] = s.store.getKey(d)
		}
	}
	s.store.lock.RLock()
	defer s.store.lock.RUnlock()
	m, _ := s.store.locationBlobMap.(*OldCurrentNewLocationBlobMap)
	for i, d := range ds {
		if hits[i] {
			continue
		}
		key := keys[i]
		if _, ok := s.table.retired[key]; ok {
			continue
		}
		loc, err := s.table.Get(key)
		if status.Code(err) == codes.NotFound {
			missing.Add(d)
			continue
		}
		if err != nil {
			return err
		}
		old := false
		if m != nil {
			old = loc.BlockIndex < len(m.oldBlocks)
		} else {
			_, old = s.store.locationBlobMap.Get(loc)
		}
		if old {
			if s.queue == nil || !s.queue.remember(m, d, key, loc) {
				urgent.Add(d)
			}
		}
	}
	return nil
}

// Scan errors, shutdown and changes in shared ownership must not turn
// missing objects into hits. Keep Buildbarn's original synchronous policy
// for urgent entries and measure the entire lock and I/O wait.
func (s *SiteIndex) RefreshUrgent(ctx context.Context, set digest.Set) (digest.Set, error) {
	start := time.Now()
	defer func() { refreshLatency.WithLabelValues("foreground").Observe(time.Since(start).Seconds()) }()
	refreshCounts.WithLabelValues("foreground").Add(float64(set.Length()))
	if q := s.queue; q != nil && set.Length() > 1 {
		select {
		case <-ctx.Done():
			return digest.EmptySet, status.FromContextError(ctx.Err()).Err()
		case q.foreground <- struct{}{}:
		}
		defer func() { <-q.foreground }()
		for ds := set.Items(); len(ds) > 0; {
			n := min(len(ds), refreshBatch)
			if err := s.packUrgent(ctx, ds[:n]); err != nil {
				return digest.EmptySet, err
			}
			ds = ds[n:]
		}
	}
	if err := ctx.Err(); err != nil {
		return digest.EmptySet, status.FromContextError(err).Err()
	}
	// Authoritative recheck, including objects that rotated during I/O,
	// oversized objects, and any bounded-index insertion that was lost.
	return s.store.FindMissing(ctx, set)
}

// Group urgent objects by physical block while serializing only competing
// foreground batches. Scans and normal readers continue during the copy.
func (s *SiteIndex) packUrgent(ctx context.Context, ds []digest.Digest) error {
	if err := ctx.Err(); err != nil {
		return status.FromContextError(err).Err()
	}
	m := s.store.locationBlobMap.(*OldCurrentNewLocationBlobMap)
	groups := make(map[uint64][]pendingKey)
	s.store.lock.RLock()
	for _, d := range ds {
		if d.GetSizeBytes() <= 0 || d.GetSizeBytes() > min(m.blockSizeBytes, int64(refreshBytes)) {
			continue
		}
		k := s.store.getKey(d)
		if _, ok := s.table.retired[k]; ok {
			continue
		}
		loc, err := s.table.Get(k)
		if status.Code(err) == codes.NotFound {
			continue
		}
		if err != nil {
			s.store.lock.RUnlock()
			return err
		}
		if loc.BlockIndex < len(m.oldBlocks) && loc.SizeBytes == d.GetSizeBytes() {
			id := m.totalBlocksReleased + uint64(loc.BlockIndex)
			groups[id] = append(groups[id], pendingKey{d, k, id, loc.OffsetBytes})
		}
	}
	s.store.lock.RUnlock()
	for _, group := range groups {
		if len(group) > 1 {
			sort.Slice(group, func(i, j int) bool { return group[i].offset < group[j].offset })
			if err := s.refreshPack(ctx, group); err != nil {
				return err
			}
		}
	}
	return nil
}

// Observe rotations even during offload bursts with no client lookups.
func (s *SiteIndex) WakeRefresh() {
	q := s.queue
	if q == nil {
		return
	}
	s.store.lock.RLock()
	m := s.store.locationBlobMap.(*OldCurrentNewLocationBlobMap)
	target := m.totalBlocksReleased + uint64(2*max(1, m.desiredOldBlocksCount/4)-1)
	s.store.lock.RUnlock()
	q.mu.Lock()
	defer q.mu.Unlock()
	for block := range q.byBlock {
		if block <= target {
			q.signal(target)
			return
		}
	}
}

// A single consumer detaches the oldest block's pending slice in O(1).
// Keep the keys in seen until completion. Sorting and I/O never hold mu.
func (q *refreshQueue) take() []pendingKey {
	q.mu.Lock()
	defer q.mu.Unlock()
	if !q.active {
		return nil
	}
	var items *pendingBlock
	oldest := q.target
	for id, v := range q.byBlock {
		if id <= oldest && len(v.waiting) > 0 {
			oldest = id
			items = v
		}
	}
	if items == nil {
		q.active = false
		return nil
	}
	batch := items.waiting
	items.waiting = nil
	return batch
}

func (q *refreshQueue) finish(batch []pendingKey) {
	q.mu.Lock()
	defer q.mu.Unlock()
	id := batch[0].block
	items := q.byBlock[id]
	for _, v := range batch {
		delete(items.seen, v.key)
	}
	if len(items.seen) == 0 {
		delete(q.byBlock, id)
	}
	q.size -= len(batch)
}

func (s *SiteIndex) RunRefresh(ctx context.Context) {
	q := s.queue
	tick := time.NewTicker(10 * time.Second)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
			s.WakeRefresh()
		case <-q.wake:
		}
		// Give concurrent presence windows a chance to merge.
		select {
		case <-ctx.Done():
			return
		case <-time.After(2 * time.Millisecond):
		}
		for ctx.Err() == nil {
			work := q.take()
			if len(work) == 0 {
				break
			}
			sort.Slice(work, func(i, j int) bool { return work[i].offset < work[j].offset })
			for len(work) > 0 && ctx.Err() == nil {
				n := min(refreshBatch, len(work))
				batch := work[:n]
				work = work[n:]
				s.runBatch(ctx, batch)
				q.finish(batch)
			}
		}
	}
}

func (s *SiteIndex) runBatch(ctx context.Context, batch []pendingKey) {
	q := s.queue
	// A successful NVMe fill supersedes a speculative HDD refresh.
	// Keep this check outside the block map lock.
	live := make([]pendingKey, 0, len(batch))
	for _, v := range batch {
		if q.hot == nil || !q.hot(v.digest) {
			live = append(live, v)
		}
	}
	refreshCounts.WithLabelValues("resident").Add(float64(len(batch) - len(live)))
	if len(live) == 0 {
		return
	}
	for attempt := 0; attempt < 3; attempt++ {
		start := time.Now()
		err := s.refreshPack(ctx, live)
		refreshLatency.WithLabelValues("background").Observe(time.Since(start).Seconds())
		if err == nil || ctx.Err() != nil {
			return
		}
		// Only drop hints, never a CAS entry. Subsequent lookups can
		// requeue them. A failed range must not block other generations.
		if attempt == 2 {
			refreshCounts.WithLabelValues("abandoned").Add(float64(len(live)))
			return
		}
		refreshCounts.WithLabelValues("retry").Inc()
		select {
		case <-ctx.Done():
			return
		case <-time.After(2 * time.Second):
		}
	}
}

// Refresh only live records still on their original absolute block.
// The block reference protects against reuse while data I/O runs unlocked.
func (s *SiteIndex) refreshPack(ctx context.Context, batch []pendingKey) error {
	m := s.store.locationBlobMap.(*OldCurrentNewLocationBlobMap)
	limit := min(int64(refreshBytes), m.blockSizeBytes)
	for len(batch) > 0 {
		var total int64
		n := 0
		for n < len(batch) && total+batch[n].digest.GetSizeBytes() <= limit {
			total += batch[n].digest.GetSizeBytes()
			n++
		}
		if n == 0 {
			return errors.New("oversize refresh")
		}
		if err := s.copyRanges(ctx, m, batch[:n], total); err != nil {
			return err
		}
		batch = batch[n:]
	}
	return nil
}

func (s *SiteIndex) copyRanges(ctx context.Context, m *OldCurrentNewLocationBlobMap, batch []pendingKey, total int64) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	payload := make([]byte, total)
	ds := make([]digest.Digest, 0, len(batch))
	live := make([]pendingKey, 0, len(batch))
	// All members come from one block. Recheck hints and acquire a
	// reader before unlocking. Never re-use a stored relative index.
	s.store.lock.RLock()
	var blockIndex int
	for _, v := range batch {
		if _, shared := s.table.retired[v.key]; shared {
			continue
		}
		loc, err := s.table.Get(v.key)
		if status.Code(err) == codes.NotFound {
			continue
		}
		if err != nil {
			s.store.lock.RUnlock()
			return err
		}
		if loc.BlockIndex >= len(m.oldBlocks) || m.totalBlocksReleased+uint64(loc.BlockIndex) != v.block ||
			loc.OffsetBytes != v.offset || loc.SizeBytes != v.digest.GetSizeBytes() {
			continue
		}
		if v.offset < 0 || v.offset > m.blockSizeBytes-loc.SizeBytes {
			s.store.lock.RUnlock()
			return status.Error(codes.DataLoss, "cold refresh outside block")
		}
		blockIndex = loc.BlockIndex
		live = append(live, v)
	}
	refreshCounts.WithLabelValues("stale").Add(float64(len(batch) - len(live)))
	if len(live) == 0 {
		s.store.lock.RUnlock()
		return nil
	}
	block := m.blockList.(*PersistentBlockList).blocks[blockIndex].block.(*blockDeviceBackedBlock)
	reader := block.openReader(0, m.blockSizeBytes)
	verdict := m.integrityCallback(blockIndex)
	s.store.lock.RUnlock()
	defer reader.Close()
	// Read adjacent ranges together. Never read gaps or assume that
	// overlapping composite slices refer to identical objects.
	var pos int64
	for len(live) > 0 {
		if err := ctx.Err(); err != nil {
			return err
		}
		n := 1
		off := live[0].offset
		size := live[0].digest.GetSizeBytes()
		for n < len(live) && live[n].offset == off+size {
			size += live[n].digest.GetSizeBytes()
			n++
		}
		pa := block.blockAllocator
		device := blockdevice.ReaderForSize(pa.blockDevice, size)
		if _, err := device.ReadAt(payload[pos:pos+size], block.deviceOffsetSectors*int64(pa.sectorSizeBytes)+off); err != nil {
			return err
		}
		refreshCounts.WithLabelValues("ranges").Inc()
		for _, v := range live[:n] {
			end := pos + v.digest.GetSizeBytes()
			b := buffer.NewCASBufferFromByteSlice(v.digest, payload[pos:end], buffer.BackendProvided(verdict))
			_, err := b.GetSizeBytes()
			b.Discard()
			if err != nil {
				return err
			}
			ds = append(ds, v.digest)
			pos = end
		}
		live = live[n:]
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := s.PutPack(ds, payload[:pos]); err != nil {
		return err
	}
	refreshCounts.WithLabelValues("packed").Add(float64(len(ds)))
	refreshCounts.WithLabelValues("packs").Inc()
	return nil
}

// ReadForReplay takes a normal block reference and lets the validated
// caller stream refill NVMe. The last generations retain Buildbarn's
// inline refresh semantics even when no room is available in the hot pool.
func (s *SiteIndex) ReadForReplay(ctx context.Context, d digest.Digest) buffer.Buffer {
	if s.queue == nil {
		return s.store.Get(ctx, d)
	}
	k := s.store.getKey(d)
	s.store.lock.RLock()
	loc, err := s.table.Get(k)
	if err != nil {
		s.store.lock.RUnlock()
		return buffer.NewBufferFromError(err)
	}
	m := s.store.locationBlobMap.(*OldCurrentNewLocationBlobMap)
	getter, old := m.Get(loc)
	if old && !s.queue.remember(m, d, k, loc) {
		s.store.lock.RUnlock()
		return s.store.Get(ctx, d)
	}
	b := getter(d)
	s.store.lock.RUnlock()
	return b
}
