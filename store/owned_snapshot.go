package store

import (
	"io"
	"log/slog"
	"path/filepath"
	"sync"

	"github.com/cockroachdb/errors"
	"github.com/cockroachdb/pebble/v2"
	"github.com/cockroachdb/pebble/v2/sstable"
)

var _ OwnerSnapshotCapturer = (*pebbleStore)(nil)

// IndexedOwnerSnapshotCapturer synchronizes the exact applied marker and pins
// the image in one apply critical section. The owner supplies the cut and is
// responsible for establishing its provenance.
type IndexedOwnerSnapshotCapturer interface {
	CaptureOwnerSnapshotAt(index uint64) (Snapshot, error)
}

// SnapshotDurableAt reports whether this capture synchronized the exact marker.
// The caller still owns the semantic correctness of the supplied cut.
func SnapshotDurableAt(snapshot Snapshot, index uint64) bool {
	durable, ok := snapshot.(interface{ DurableAt(uint64) bool })
	return ok && durable.DurableAt(index)
}

// ValidateSnapshotMarker checks the original marker while the bootstrap owner
// still has exclusive use of the FSM, before it writes the configuration.
func (s *pebbleStore) ValidateSnapshotMarker(index uint64) error {
	if err := s.lockOpenDB(); err != nil {
		return err
	}
	defer s.dbMu.RUnlock()
	return s.validateSnapshotMarkerLocked(index)
}

func (s *pebbleStore) validateSnapshotMarkerLocked(index uint64) error {
	existing, present, err := s.readAppliedIndexWithWidthLocked(true)
	if err != nil {
		return err
	}
	if present && existing > index {
		return errors.WithStack(errors.Newf("applied index %d ahead of requested snapshot index %d", existing, index))
	}
	return nil
}

func (s *pebbleStore) CaptureOwnerSnapshot() (Snapshot, error) {
	return s.captureOwnerSnapshot(nil)
}

func (s *pebbleStore) CaptureOwnerSnapshotAt(index uint64) (Snapshot, error) {
	return s.captureOwnerSnapshot(&index)
}

func (s *pebbleStore) captureOwnerSnapshot(index *uint64) (Snapshot, error) {
	// ApplyRaftEntry can span multiple DB sections. Keep both locks across
	// the optional marker sync and pin acquisition. After that the owned
	// pin protects this generation through serialization.
	s.applyMu.Lock()
	defer s.applyMu.Unlock()
	if err := s.lockOpenDB(); err != nil {
		return nil, err
	}
	defer s.dbMu.RUnlock()
	if index != nil {
		if err := s.validateSnapshotMarkerLocked(*index); err != nil {
			return nil, err
		}
		if err := s.syncAppliedIndexLocked(*index); err != nil {
			return nil, err
		}
	}
	pin := s.db.NewSnapshot()
	s.ownedSnapshotPins.Add(1)
	return &ownedPebbleSnapshot{
		durableIndex:       index,
		newWritable:        newTransientSnapshotWritable,
		owner:              s,
		pin:                pin,
		keys:               s.keys,
		format:             s.db.TableFormat(),
		storeDir:           s.dir,
		useSST:             s.sstIngestSnapshots && s.keys == pebbleLegacyKeys,
		targetFileBytes:    s.sstIngestTargetFileBytes,
		disableCompression: s.cipher != nil,
		log:                s.log,
	}, nil
}

type ownedPebbleSnapshot struct {
	durableIndex       *uint64
	newWritable        snapshotWritableConstructor
	mu                 sync.Mutex // orders serialization and release of the pin
	owner              *pebbleStore
	pin                *pebble.Snapshot
	keys               pebbleKeyFormat
	format             sstable.TableFormat
	storeDir           string
	useSST             bool
	targetFileBytes    uint64
	disableCompression bool
	log                *slog.Logger
	closeErr           error
}

func (s *ownedPebbleSnapshot) DurableAt(index uint64) bool {
	return s.durableIndex != nil && *s.durableIndex == index
}

func (s *ownedPebbleSnapshot) WriteTo(w io.Writer) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.pin == nil {
		return 0, errors.New("owned snapshot is closed")
	}
	// Recount V11 controls on the pinned cut during serialization, before
	// either writer can publish bytes or attempt an SST fallback.
	route, err := s.owner.routeRecord(s.pin)
	if err != nil {
		return 0, err
	}
	if route.DedicatedControl {
		if err := s.owner.verifyNativeV4Controls(s.pin); err != nil {
			return 0, err
		}
	}
	if s.useSST {
		metadata, err := readPebbleSnapshotMetadata(s.pin)
		if err != nil {
			return 0, err
		}
		dir := filepath.Clean(s.storeDir)
		bundle, err := buildSnapshotSSTs(s.pin, s.format, filepath.Dir(dir), filepath.Base(dir)+"-sst-ingest-", metadata, s.targetFileBytes, s.disableCompression, s.newWritable)
		if err == nil {
			defer bundle.Close()
			return bundle.WriteTo(w)
		}
		if s.log != nil {
			s.log.Warn("failed to build owned SST ingest snapshot; using legacy stream", "error", err)
		}
		return s.writeLegacySnapshot(w, metadata.LastCommitTS)
	}
	lastCommitTS, err := readPebbleUint64(s.pin, s.keys.meta(metaLastCommitTSBytes))
	if err != nil {
		return 0, err
	}
	return s.writeLegacySnapshot(w, lastCommitTS)
}

func (s *ownedPebbleSnapshot) writeLegacySnapshot(w io.Writer, lastCommitTS uint64) (int64, error) {
	n, err := s.keys.newSnapshot(s.pin, lastCommitTS).WriteTo(w)
	return n, errors.Wrap(err, "write owned Pebble snapshot")
}

func (s *ownedPebbleSnapshot) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.pin != nil {
		s.closeErr = errors.WithStack(s.pin.Close())
		s.pin = nil
		if s.closeErr == nil {
			s.owner.ownedSnapshotPins.Add(-1)
			s.owner = nil
		}
	}
	return s.closeErr
}

func (s *pebbleStore) checkOwnedSnapshotPinsLocked() error {
	if pins := s.ownedSnapshotPins.Load(); pins != 0 {
		return errors.WithStack(errors.Newf("source has %d unreleased owned snapshot pins", pins))
	}
	return nil
}
