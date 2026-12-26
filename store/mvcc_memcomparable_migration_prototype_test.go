//go:build mvcc_memcomparable_prototype

package store

import (
	"bytes"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/cockroachdb/pebble/v2"
	"github.com/cockroachdb/pebble/v2/vfs"
)

const (
	prototypeLegacyDir = "legacy"
	prototypeActive    = "active-mvcc"
)

func prototypeOptions(format prototypeKeyFormat) *pebble.Options {
	options := &pebble.Options{}
	if format != prototypeLegacy {
		comparer := *pebble.DefaultComparer
		comparer.Name = "elastickv.prototype.mvcc." + string(format)
		options.Comparer = &comparer
	}
	return options
}

type prototypeStore struct {
	*pebble.DB
	lock *pebble.Lock
}

func (s *prototypeStore) Close() error {
	return errors.Join(s.DB.Close(), s.lock.Close())
}

// prototypeOpenAtStartup owns a scratch root for the lifetime of the opened
// store. It detects a v1 manifest, migrates before opening for writes, and
// refuses any active marker it cannot parse. This API is experiment-only.
func prototypeOpenAtStartup(root string, format prototypeKeyFormat, beforePublish func() error) (_ *prototypeStore, resultErr error) {
	if format != prototypeTiKV && format != prototypeEscape {
		return nil, fmt.Errorf("unsupported target format %q", format)
	}
	lock, err := pebble.LockDirectory(root, vfs.Default)
	if err != nil {
		return nil, err
	}
	defer func() {
		if resultErr != nil {
			resultErr = errors.Join(resultErr, lock.Close())
		}
	}()

	target, err := prototypeSelectTarget(root, format, beforePublish)
	if err != nil {
		return nil, err
	}
	options := prototypeOptions(format)
	options.ErrorIfNotExists = true
	db, err := pebble.Open(target, options)
	if err != nil {
		return nil, err
	}
	return &prototypeStore{DB: db, lock: lock}, nil
}

func prototypeSelectTarget(root string, format prototypeKeyFormat, beforePublish func() error) (string, error) {
	marker, err := os.ReadFile(filepath.Join(root, prototypeActive))
	switch {
	case err == nil:
		version, dir, ok := strings.Cut(strings.TrimSuffix(string(marker), "\n"), " ")
		if !ok || version != string(format) || !strings.HasPrefix(dir, ".mvcc-build-") ||
			strings.ContainsAny(dir, "/\\\r\n ") || filepath.Base(dir) != dir {
			return "", fmt.Errorf("invalid active MVCC marker %q", marker)
		}
		return filepath.Join(root, dir), nil
	case !errors.Is(err, fs.ErrNotExist):
		return "", err
	}

	legacy := filepath.Join(root, prototypeLegacyDir)
	desc, err := pebble.Peek(legacy, vfs.Default)
	if err == nil && !desc.Exists {
		return "", fmt.Errorf("legacy path has no Pebble manifest: %s", legacy)
	}
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return "", err
	}
	target, err := os.MkdirTemp(root, ".mvcc-build-")
	if err != nil {
		return "", err
	}
	if err := prototypeBuildTarget(target, legacy, format, desc != nil); err != nil {
		return "", errors.Join(err, os.RemoveAll(target))
	}
	if beforePublish != nil {
		if err := beforePublish(); err != nil {
			return "", errors.Join(err, os.RemoveAll(target))
		}
	}
	// From this point on the target might be selected by a durable marker.
	// Leave it intact if publication returns an error.
	if err := prototypePublishTarget(root, target, format); err != nil {
		return "", err
	}
	return target, nil
}

func prototypeBuildTarget(target, legacy string, format prototypeKeyFormat, migrate bool) (resultErr error) {
	dest, err := pebble.Open(target, prototypeOptions(format))
	if err != nil {
		return err
	}
	if !migrate {
		return dest.Close()
	}
	options := prototypeOptions(prototypeLegacy)
	options.ReadOnly = true
	options.ErrorIfNotExists = true
	source, err := pebble.Open(legacy, options)
	if err != nil {
		return errors.Join(err, dest.Close())
	}
	defer func() { resultErr = errors.Join(resultErr, source.Close()) }()
	copyErr := prototypeCopyRows(source, dest, format)
	closeErr := dest.Close()
	if err := errors.Join(copyErr, closeErr); err != nil {
		return err
	}

	options = prototypeOptions(format)
	options.ReadOnly = true
	options.ErrorIfNotExists = true
	dest, err = pebble.Open(target, options)
	if err != nil {
		return err
	}
	return errors.Join(prototypeVerifyCopy(source, dest, format), dest.Close())
}

func prototypeConvertRow(format prototypeKeyFormat, raw, value []byte) ([]byte, error) {
	switch {
	case bytes.Equal(raw, metaAppliedIndexBytes), bytes.Equal(raw, metaLastCommitTSBytes),
		bytes.Equal(raw, metaMinRetainedTSBytes), bytes.Equal(raw, metaPendingMinRetainedTSBytes):
		if len(value) != 8 {
			return nil, fmt.Errorf("invalid uint64 metadata at %x", raw)
		}
		return append([]byte{prototypeMetadataTag}, raw...), nil
	case isPebbleMetaKey(raw):
		return nil, fmt.Errorf("prototype cannot migrate this control metadata: %x", raw)
	case len(raw) < timestampSize:
		return nil, fmt.Errorf("invalid legacy key length: %x", raw)
	}
	_, _, state, err := decodeValueHeader(value)
	if err != nil {
		return nil, err
	}
	if state != 0 {
		return nil, errors.New("prototype migration only supports plaintext values")
	}
	key, ts := decodeKeyView(raw)
	return format.version(nil, key, ts), nil
}

func prototypeVisit(db *pebble.DB, visit func([]byte, []byte) error) (count int, resultErr error) {
	iter, err := db.NewIter(nil)
	if err != nil {
		return 0, err
	}
	defer func() { resultErr = errors.Join(resultErr, iter.Close()) }()
	for valid := iter.First(); valid; valid = iter.Next() {
		value, err := iter.ValueAndErr()
		if err != nil {
			return count, err
		}
		if err := visit(iter.Key(), value); err != nil {
			return count, err
		}
		count++
	}
	return count, iter.Error()
}

func prototypeCopyRows(source, dest *pebble.DB, format prototypeKeyFormat) error {
	batch := dest.NewBatch()
	defer batch.Close()
	_, err := prototypeVisit(source, func(raw, value []byte) error {
		// Preserve the pending retention floor and restart its physical scan.
		value = prototypeRetentionValue(raw, value)
		key, err := prototypeConvertRow(format, raw, value)
		if err != nil {
			return err
		}
		if err := batch.Set(key, value, nil); err != nil {
			return err
		}
		if batch.Count() >= 1024 {
			if err := batch.Commit(pebble.NoSync); err != nil {
				return err
			}
			batch.Reset()
		}
		return nil
	})
	if err != nil {
		return err
	}
	if err := batch.Commit(pebble.Sync); err != nil {
		return err
	}
	return dest.Flush()
}

func prototypeVerifyCopy(source, dest *pebble.DB, format prototypeKeyFormat) error {
	sourceCount, err := prototypeVisit(source, func(raw, value []byte) error {
		value = prototypeRetentionValue(raw, value)
		key, err := prototypeConvertRow(format, raw, value)
		if err != nil {
			return err
		}
		got, closer, err := dest.Get(key)
		if err != nil {
			return err
		}
		equal := bytes.Equal(got, value)
		if !equal {
			return errors.Join(fmt.Errorf("converted row differs at %x", key), closer.Close())
		}
		return closer.Close()
	})
	if err != nil {
		return err
	}
	destCount, err := prototypeVisit(dest, func([]byte, []byte) error { return nil })
	if err == nil && sourceCount != destCount {
		return fmt.Errorf("converted row count differs: %d vs %d", sourceCount, destCount)
	}
	return err
}

func prototypePublishTarget(root, target string, format prototypeKeyFormat) error {
	if err := prototypeSyncDir(target); err != nil {
		return err
	}
	// Persist the target directory entry before referencing it.
	if err := prototypeSyncDir(root); err != nil {
		return err
	}
	temp, err := os.CreateTemp(root, ".active-mvcc-")
	if err != nil {
		return err
	}
	defer os.Remove(temp.Name())
	_, writeErr := fmt.Fprintf(temp, "%s %s\n", format, filepath.Base(target))
	if err := errors.Join(writeErr, temp.Sync(), temp.Close()); err != nil {
		return err
	}
	if err := os.Rename(temp.Name(), filepath.Join(root, prototypeActive)); err != nil {
		return err
	}
	return prototypeSyncDir(root)
}

func prototypeSyncDir(path string) error {
	dir, err := os.Open(path)
	if err != nil {
		return err
	}
	return errors.Join(dir.Sync(), dir.Close())
}

func TestMemComparablePrototypeStartupMigration(t *testing.T) {
	for _, format := range []prototypeKeyFormat{prototypeTiKV, prototypeEscape} {
		t.Run(string(format), func(t *testing.T) {
			root := t.TempDir()
			legacy := filepath.Join(root, prototypeLegacyDir)
			old, err := pebble.Open(legacy, prototypeOptions(prototypeLegacy))
			if err != nil {
				t.Fatal(err)
			}
			rows := []struct{ old, new, value []byte }{
				{encodeKey([]byte("a"), 9), format.version(nil, []byte("a"), 9), encodeValue(nil, true, 0, 0)},
				{encodeKey([]byte("a"), 2), format.version(nil, []byte("a"), 2), encodeValue([]byte("TTL"), false, 42, 0)},
				{encodeKey([]byte("a\x00\xff"), 2), format.version(nil, []byte("a\x00\xff"), 2), encodeValue([]byte("binary"), false, 0, 0)},
				{encodeKey([]byte("!redis|fence"), 7), format.version(nil, []byte("!redis|fence"), 7), encodeValue([]byte("fence"), false, 0, 0)},
				{metaAppliedIndexBytes, append([]byte{prototypeMetadataTag}, metaAppliedIndexBytes...), []byte{3, 0, 0, 0, 0, 0, 0, 0}},
			}
			for _, row := range rows {
				if err := old.Set(row.old, row.value, pebble.Sync); err != nil {
					t.Fatal(err)
				}
			}
			pendingFloor := []byte{8, 0, 0, 0, 0, 0, 0, 0}
			withCursor := append(bytes.Clone(pendingFloor), 9, 0, 0, 0)
			withCursor = append(withCursor, encodeKey([]byte("a"), 2)...)
			if err := old.Set(metaPendingMinRetainedTSBytes, withCursor, pebble.Sync); err != nil {
				t.Fatal(err)
			}
			// Leave the fixture in the WAL. Read-only source open must
			// still see committed rows that never made it into an SST.
			if err := old.Close(); err != nil {
				t.Fatal(err)
			}

			interrupted := errors.New("injected before activation")
			if db, err := prototypeOpenAtStartup(root, format, func() error { return interrupted }); !errors.Is(err, interrupted) {
				if db != nil {
					db.Close()
				}
				t.Fatalf("error = %v", err)
			}
			if _, err := os.Stat(filepath.Join(root, prototypeActive)); !errors.Is(err, fs.ErrNotExist) {
				t.Fatalf("activation was published: %v", err)
			}

			db, err := prototypeOpenAtStartup(root, format, nil)
			if err != nil {
				t.Fatal(err)
			}
			for _, row := range rows {
				prototypeCheckRow(t, db.DB, row.new, row.value)
			}
			prototypeCheckRow(t, db.DB, append([]byte{prototypeMetadataTag}, metaPendingMinRetainedTSBytes...), pendingFloor)
			newKey := format.version(nil, []byte("written after conversion"), 100)
			if err := db.Set(newKey, []byte("new value"), pebble.Sync); err != nil {
				t.Fatal(err)
			}
			if err := db.Close(); err != nil {
				t.Fatal(err)
			}

			target, err := prototypeSelectTarget(root, format, nil)
			if err != nil {
				t.Fatal(err)
			}
			if legacyReader, err := pebble.Open(target, &pebble.Options{ReadOnly: true, ErrorIfNotExists: true}); err == nil {
				legacyReader.Close()
				t.Fatal("legacy comparer could open the v2 target")
			} else if !strings.Contains(err.Error(), "comparer") {
				t.Fatalf("expected comparer rejection: %v", err)
			}
			db, err = prototypeOpenAtStartup(root, format, func() error { return errors.New("must not migrate again") })
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			prototypeCheckRow(t, db.DB, newKey, []byte("new value"))
		})
	}
}

func TestMemComparablePrototypeStartupFailsClosed(t *testing.T) {
	t.Run("unknown marker", func(t *testing.T) {
		root := t.TempDir()
		if err := os.WriteFile(filepath.Join(root, prototypeActive), []byte("v99 missing\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		prototypeExpectOpenError(t, root, "invalid active MVCC marker")
	})
	t.Run("encrypted row", func(t *testing.T) {
		root := t.TempDir()
		db, err := pebble.Open(filepath.Join(root, prototypeLegacyDir), prototypeOptions(prototypeLegacy))
		if err != nil {
			t.Fatal(err)
		}
		if err := db.Set(encodeKey([]byte("encrypted"), 7), encodeValue([]byte("envelope"), false, 0, 1), pebble.Sync); err != nil {
			t.Fatal(err)
		}
		if err := db.Close(); err != nil {
			t.Fatal(err)
		}
		prototypeExpectOpenError(t, root, "only supports plaintext")
		if _, err := os.Stat(filepath.Join(root, prototypeActive)); !errors.Is(err, fs.ErrNotExist) {
			t.Fatalf("activation was published: %v", err)
		}
	})
	t.Run("empty root", func(t *testing.T) {
		root := t.TempDir()
		db, err := prototypeOpenAtStartup(root, prototypeEscape, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close()
		if _, err := os.Stat(filepath.Join(root, prototypeActive)); err != nil {
			t.Fatal(err)
		}
		if other, err := prototypeOpenAtStartup(root, prototypeEscape, nil); err == nil {
			other.Close()
			t.Fatal("second startup acquired the same root")
		}
	})
}

func prototypeExpectOpenError(t *testing.T, root, message string) {
	t.Helper()
	db, err := prototypeOpenAtStartup(root, prototypeEscape, nil)
	if err == nil {
		db.Close()
		t.Fatal("startup unexpectedly succeeded")
	}
	if !strings.Contains(err.Error(), message) {
		t.Fatalf("error = %v, want %q", err, message)
	}
}

func prototypeCheckRow(t *testing.T, db *pebble.DB, key, want []byte) {
	t.Helper()
	got, closer, err := db.Get(key)
	if err != nil {
		t.Fatal(err)
	}
	defer closer.Close()
	if !bytes.Equal(got, want) {
		t.Fatalf("value at %x = %x, want %x", key, got, want)
	}
}

func prototypeRetentionValue(key, value []byte) []byte {
	if bytes.Equal(key, metaPendingMinRetainedTSBytes) && len(value) > timestampSize {
		return value[:timestampSize]
	}
	return value
}
