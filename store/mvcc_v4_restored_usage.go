package store

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"strings"
)

type v4AllowanceAddress struct{ job, bracket uint64 }

type v4RestoredUsage struct {
	used          map[v4AllowanceAddress]V4ControlCapacity
	dirs          map[[sha256.Size]byte]v4AllowanceAddress
	source        map[v4AllowanceAddress]bool
	abortReserved V4ControlCapacity
}

func (u *v4RestoredUsage) measureRecord(key, value []byte) error {
	prefix := []byte(strings.TrimPrefix(v4AbortReservePrefix, v4BracketPrefix))
	if bytes.HasPrefix(key, prefix) {
		return u.measureAbortReserve(key[len(prefix):], value)
	}
	return u.measureStreamRecord(key, value)
}

func (u *v4RestoredUsage) measureAbortReserve(key, value []byte) error {
	if len(key) != v4SequenceBytes {
		return errV4StoredCapacity
	}
	size, err := v4AbortReserveSize(value)
	if err != nil {
		return err
	}
	job := binary.BigEndian.Uint64(key)
	if !validV4JobID(job) {
		return errV4StoredCapacity
	}
	u.abortReserved.Records++
	extra := size + int64(v4ControlFieldPairBytes+len(v4ParticipantAbortKey(job)))
	if u.abortReserved.Bytes > newV4ControlBudget().remainingBytes-extra {
		return ErrInvalidExportBudget
	}
	u.abortReserved.Bytes += extra
	return nil
}

func (u *v4RestoredUsage) measureStreamRecord(key, value []byte) error {
	if address, found := v4SourceRecordAllowance(key); found {
		if address.bracket != 0 {
			sequence := binary.BigEndian.Uint64(key[len(key)-v4SequenceBytes:])
			u.source[address] = u.source[address] || sequence == 0
		}
		u.add(address, len(v4BracketPrefix)+len(key), len(value))
		return nil
	}
	if len(key) != 3*v4SequenceBytes+1 {
		return nil
	}
	address := v4AllowanceAddress{binary.BigEndian.Uint64(key), binary.BigEndian.Uint64(key[v4SequenceBytes:])}
	kind := key[2*v4SequenceBytes]
	switch kind {
	case 'h', 'n', 'r', 's', 't', 'p':
	case 'l':
		if err := u.registerV4PageDirectory(address, value); err != nil {
			return err
		}
	default:
		return nil
	}
	if !validV4JobID(address.job) {
		return errV4StoredCapacity
	}
	u.add(address, len(v4BracketPrefix)+len(key), len(value))
	return nil
}

func (u v4RestoredUsage) registerV4PageDirectory(address v4AllowanceAddress, value []byte) error {
	if len(value) != v4ProfileBytes {
		return errV4StoredCapacity
	}
	var digest [sha256.Size]byte
	copy(digest[:], value)
	if prior, ok := u.dirs[digest]; ok && prior != address {
		return errV4StoredCapacity
	}
	u.dirs[digest] = address
	return nil
}

func v4SourceRecordAllowance(key []byte) (v4AllowanceAddress, bool) {
	if prefix := []byte(strings.TrimPrefix(v4SourceExportPrefix, v4BracketPrefix)); len(key) == len(prefix)+3*v4SequenceBytes &&
		bytes.HasPrefix(key, prefix) {
		key = key[len(prefix):]
		return v4AllowanceAddress{binary.BigEndian.Uint64(key), binary.BigEndian.Uint64(key[v4SequenceBytes:])}, true
	}
	for _, prefix := range []string{v4SourcePreparationPrefix, v4TargetPreparationPrefix, v4DecisionPrefix, v4AbortPrefix} {
		suffix := strings.TrimPrefix(prefix, v4BracketPrefix)
		if len(key) == len(suffix)+v4SequenceBytes && bytes.HasPrefix(key, []byte(suffix)) {
			return v4AllowanceAddress{job: binary.BigEndian.Uint64(key[len(suffix):])}, true
		}
	}
	return v4AllowanceAddress{}, false
}

func (u v4RestoredUsage) measureDirectory(key, value []byte) error {
	if len(key) != sha256.Size+v4SequenceBytes {
		return nil
	}
	var digest [sha256.Size]byte
	copy(digest[:], key)
	if address, found := u.dirs[digest]; found {
		u.add(address, len(v4PageIndexPrefix)+len(key), len(value))
	}
	return nil
}

func (u v4RestoredUsage) add(address v4AllowanceAddress, key, value int) {
	used := u.used[address]
	used.Records++
	used.Bytes += int64(key) + int64(value) + v4ControlFieldPairBytes
	u.used[address] = used
}
