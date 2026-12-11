package store

import (
	"crypto/sha256"
	"os"

	"github.com/bootjp/elastickv/internal/atomicdir"
	"github.com/cockroachdb/errors"
)

// OpenRecoveredRaftPebbleStore consumes the startup lock and opens the
// recovered image with its declared comparer.
func (p *PebbleLifecycle) OpenRecoveredRaftPebbleStore(options ...PebbleStoreOption) (MVCCStore, error) {
	if _, err := p.RecoverExisting(false); err != nil {
		return nil, errors.Join(err, p.Close())
	}
	format, err := detectPebbleKeyFormat(p.dir)
	if err != nil {
		return nil, errors.Join(err, p.Close())
	}
	s, err := p.openInFormat(format, options...)
	if err != nil {
		return nil, err
	}
	if format == pebbleMemComparableKeys && s.mvccActivationIndex.Load() == 0 {
		return nil, errors.Join(errors.New("v2 Raft FSM has no durable activation"), s.Close())
	}
	return s, nil
}

// OpenWaitingRaftPebbleStore consumes the startup lock. Only an absent
// image receives the enrollment marker. WAL recovery authenticates an
// existing waiting or installed image before allowing it to serve.
func (p *PebbleLifecycle) OpenWaitingRaftPebbleStore(binding [sha256.Size]byte, options ...PebbleStoreOption) (MVCCStore, error) {
	if binding == [sha256.Size]byte{} {
		return nil, errors.Join(errors.New("waiting learner FSM enrollment binding is required"), p.Close())
	}
	exists, err := p.RecoverExisting(false)
	if err != nil {
		return nil, errors.Join(err, p.Close())
	}
	if !exists {
		if _, err := atomicdir.Lstat(p.dir); !errors.Is(err, os.ErrNotExist) {
			return nil, errors.Join(errors.New("waiting learner requires a missing image or existing database"), err, p.Close())
		}
		if err := createWaitingMVCCFSM(p.dir, binding, options); err != nil {
			return nil, errors.Join(err, p.Close())
		}
	}
	s, err := p.openInFormat(pebbleMemComparableKeys, options...)
	if err != nil {
		return nil, err
	}
	return s, nil
}
