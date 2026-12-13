package site

import (
	"bufio"
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sort"
	"sync"

	"github.com/buildbarn/bb-storage/pkg/digest"
)

// Small objects share a single append and fsync. A record contains a
// CRC-protected operation and digest, followed by the immutable payload
// for inserts. No write pointers or metadata pages need in-place updates.
const (
	inlineLimit  = 64 << 10
	inlineFile   = "small-v1.log"
	inlineBudget = 256 << 20
	compactAt    = 512 << 20
	headerBytes  = 45
)

type smallLog struct {
	mu        sync.RWMutex
	name      string
	needsSync bool
	file      *os.File
	end       int64
	loc       map[item]int64
}
type smallWrite struct {
	key  item
	data []byte // nil is a tombstone after durable offload
	done chan error
}

func (j *smallLog) Close() error {
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.file.Close()
}

func header(key item, remove bool) [headerBytes]byte {
	var b [headerBytes]byte
	if remove {
		b[0] = 1
	}
	d, _ := key.digest()
	copy(b[1:], encode(d))
	binary.LittleEndian.PutUint32(b[41:], crc32.ChecksumIEEE(b[:41]))
	return b
}

// Recover complete records, validating the payload against its SHA-256.
// Ignore a short final append. Never truncate on an unrecognized header.
func (j *smallLog) recover() error {
	r := bufio.NewReaderSize(j.file, 128<<10)
	var head [headerBytes]byte
	buf := make([]byte, inlineLimit)
	for {
		if _, err := io.ReadFull(r, head[:]); err != nil {
			if err == io.EOF {
				return nil
			}
			if err == io.ErrUnexpectedEOF {
				break
			}
			return err
		}
		if head[0] > 1 || binary.LittleEndian.Uint32(head[41:]) != crc32.ChecksumIEEE(head[:41]) {
			return errors.New("invalid NVMe journal header")
		}
		d, err := decode(head[1:41])
		if err != nil || d.GetSizeBytes() > inlineLimit {
			return errors.New("invalid NVMe journal digest")
		}
		key := id(d)
		if head[0] == 1 {
			delete(j.loc, key)
			j.end += headerBytes
			continue
		}
		data := buf[:key.Size]
		if _, err := io.ReadFull(r, data); err != nil {
			if err == io.EOF || err == io.ErrUnexpectedEOF {
				break
			}
			return err
		}
		sum := sha256.Sum256(data)
		if !bytes.Equal(sum[:], head[1:33]) {
			events.WithLabelValues("hot_corrupt").Inc()
			delete(j.loc, key)
		} else {
			j.loc[key] = j.end + headerBytes
		}
		j.end += headerBytes + key.Size
	}
	if err := j.file.Truncate(j.end); err != nil {
		return err
	}
	return j.file.Sync()
}

func (h *hotPool) openSmall() error {
	name := filepath.Join(h.root, inlineFile)
	if info, err := os.Lstat(name); err == nil && !info.Mode().IsRegular() {
		return errors.New("invalid hot journal")
	}
	f, err := os.OpenFile(name, os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return err
	}
	j := &smallLog{name: name, file: f, loc: make(map[item]int64)}
	if err = j.recover(); err == nil {
		err = syncDirectory(h.root)
	}
	if err != nil {
		f.Close()
		return err
	}
	for _, key := range j.ordered() {
		if old := h.names[key]; old != nil {
			// A lost directory update can resurrect an already retired file.
			// The recovered journal copy has passed full SHA-256 verification.
			if err := os.Remove(filepath.Join(h.root, hotName(key))); err != nil {
				f.Close()
				return err
			}
			h.drop(old.Value.(*hotEntry))
		}
		if key.Size > h.block {
			f.Close()
			return errors.New("conflicting hot journal record")
		}
		h.add(key, true)
	}
	h.commits = make(chan *smallWrite, 128)
	h.small = j
	return nil
}

func (j *smallLog) ordered() []item {
	keys := make([]item, 0, len(j.loc))
	for k := range j.loc {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(a, b int) bool { return j.loc[keys[a]] < j.loc[keys[b]] })
	return keys
}

// Called only by the elected writer. Readers retain the old generation
// while live records are compacted into a separate, bounded file.
func (j *smallLog) compact() error {
	name := j.name
	tmp, err := os.CreateTemp(filepath.Dir(name), ".incoming-")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	current := j.file
	defer func() {
		if j.file == current {
			tmp.Close()
		}
	}()
	w := bufio.NewWriterSize(tmp, 256<<10)
	loc := make(map[item]int64, len(j.loc))
	buf := make([]byte, inlineLimit)
	var end int64
	for _, key := range j.ordered() {
		off := j.loc[key]
		if _, err := current.ReadAt(buf[:key.Size], off); err != nil {
			return err
		}
		head := header(key, false)
		if _, err := w.Write(head[:]); err != nil {
			return err
		}
		if _, err := w.Write(buf[:key.Size]); err != nil {
			return err
		}
		loc[key] = end + headerBytes
		end += headerBytes + key.Size
	}
	if err := w.Flush(); err != nil {
		return err
	}
	if err := tmp.Sync(); err != nil {
		return err
	}
	if err := os.Rename(tmp.Name(), name); err != nil {
		return err
	}
	j.mu.Lock()
	j.file, j.end, j.loc = tmp, end, loc
	j.mu.Unlock()
	current.Close()
	events.WithLabelValues("hot_compact").Inc()
	j.needsSync = true
	return j.syncName()
}

func (j *smallLog) syncName() error {
	if j.needsSync {
		if err := syncDirectory(filepath.Dir(j.name)); err != nil {
			return err
		}
		j.needsSync = false
	}
	return nil
}

func (j *smallLog) appendBatch(batch []*smallWrite) error {
	if err := j.syncName(); err != nil {
		return err
	}
	if j.end >= compactAt && batch[0].data != nil {
		if err := j.compact(); err != nil {
			return err
		}
	}
	var buf bytes.Buffer
	for _, w := range batch {
		head := header(w.key, w.data == nil)
		buf.Write(head[:])
		buf.Write(w.data)
	}
	if _, err := j.file.WriteAt(buf.Bytes(), j.end); err != nil {
		return errors.Join(err, j.file.Truncate(j.end))
	}
	if err := j.file.Sync(); err != nil {
		return errors.Join(err, j.file.Truncate(j.end))
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	for _, w := range batch {
		j.end += headerBytes
		if w.data == nil {
			delete(j.loc, w.key)
		} else {
			j.loc[w.key] = j.end
			j.end += w.key.Size
		}
	}
	return nil
}

// Submitters arriving during an fsync are committed as one group by
// the next lock holder. No idle batching delay or dedicated goroutine.
func (h *hotPool) putSmall(d digest.Digest, data []byte) error {
	w := &smallWrite{id(d), data, make(chan error, 1)}
	h.commits <- w
	h.writer.Lock()
	defer h.writer.Unlock()
	select {
	case err := <-w.done:
		return err
	default:
	}
	batch := make([]*smallWrite, len(h.commits))
	for i := range batch {
		batch[i] = <-h.commits
	}
	err := h.small.appendBatch(batch)
	for _, b := range batch {
		b.done <- err
	}
	events.WithLabelValues("hot_commit").Inc()
	return <-w.done
}
func (h *hotPool) readSmall(key item) (io.ReadCloser, error) {
	j := h.small
	j.mu.RLock()
	defer j.mu.RUnlock()
	off, ok := j.loc[key]
	if !ok {
		return nil, os.ErrNotExist
	}
	data := make([]byte, key.Size)
	if _, err := j.file.ReadAt(data, off); err != nil {
		return nil, err
	}
	return io.NopCloser(bytes.NewReader(data)), nil
}
func (h *hotPool) removeSmall(batch []coldCandidate) error {
	if len(batch) == 0 {
		return nil
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	var remove []*smallWrite
	for _, c := range batch {
		e := c.entry
		if el := h.names[e.key]; el != nil && el.Value == e && e.version == c.version {
			remove = append(remove, &smallWrite{key: e.key})
		}
	}
	if len(remove) == 0 {
		return nil
	}
	h.writer.Lock()
	err := h.small.appendBatch(remove)
	h.writer.Unlock()
	if err != nil {
		return err
	}
	for _, w := range remove {
		h.drop(h.names[w.key].Value.(*hotEntry))
	}
	h.notify()
	return nil
}
