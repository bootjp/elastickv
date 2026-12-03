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

func (s *pebbleStore) CaptureOwnerSnapshot() (Snapshot, error) {
	// ApplyRaftEntry can span multiple DB sections. Take the pin between
	// entries and keep dbMu only long enough to sample this DB generation.
	// The owner retires the pin before replacing or closing that generation.
	s.applyMu.Lock()
	defer s.applyMu.Unlock()
	s.dbMu.RLock()
	defer s.dbMu.RUnlock()
	s.ownedSnapshotPins.Add(1)
	return &ownedPebbleSnapshot{
		newWritable:        newTransientSnapshotWritable,
		owner:              s,
		pin:                s.db.NewSnapshot(),
		format:             s.db.TableFormat(),
		storeDir:           s.dir,
		useSST:             s.sstIngestSnapshots,
		targetFileBytes:    s.sstIngestTargetFileBytes,
		disableCompression: s.cipher != nil,
		log:                s.log,
	}, nil
}

type ownedPebbleSnapshot struct {
	newWritable        snapshotWritableConstructor
	mu                 sync.Mutex // orders serialization and release of the pin
	owner              *pebbleStore
	pin                *pebble.Snapshot
	format             sstable.TableFormat
	storeDir           string
	useSST             bool
	targetFileBytes    uint64
	disableCompression bool
	log                *slog.Logger
	closeErr           error
}

func (s *ownedPebbleSnapshot) WriteTo(w io.Writer) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.pin == nil {
		return 0, errors.New("owned snapshot is closed")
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
		return (&pebbleSnapshot{snapshot: s.pin, lastCommitTS: metadata.LastCommitTS}).WriteTo(w)
	}
	lastCommitTS, err := readPebbleSnapshotLastCommitTS(s.pin)
	if err != nil {
		return 0, err
	}
	return (&pebbleSnapshot{snapshot: s.pin, lastCommitTS: lastCommitTS}).WriteTo(w)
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
