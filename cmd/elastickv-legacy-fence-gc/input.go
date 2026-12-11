package main

import (
	"bufio"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"math"
	"os"
	"strings"

	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
)

const maxMetadataBytes = 64 << 10
const maxCandidateLineBytes = 2*store.MaxLegacyRedisFenceKeyBytes + 2

type captureManifest struct {
	Snapshot string `json:"snapshot"`
	Count    uint64 `json:"candidate_count"`
	SHA      string `json:"hex_manifest_sha256"`
}

type checkpoint struct {
	Cursor, Deleted, Protected, Updated, Absent uint64
	CandidateSHA                                string `json:"candidate_sha256,omitempty"`
}

type writerEvidence struct {
	Snapshot              string `json:"snapshot"`
	CandidateSHA          string `json:"candidate_sha256"`
	LegacyRedisWriterOnly bool   `json:"legacy_redis_writer_only"`
	Source                string `json:"source"`
}

type inputs struct {
	captureManifest
	checkpoint
	checkpointSHA, writerSHA string
}

func loadInputs(opts options) (inputs, error) {
	manifest, err := loadCandidateManifest(opts.manifest)
	in := inputs{captureManifest: manifest}
	if err != nil {
		return in, err
	}
	data, err := readSmallFile(opts.checkpoint)
	if err != nil {
		return in, err
	}
	in.Cursor = math.MaxUint64
	if err := json.Unmarshal(data, &in.checkpoint); err != nil {
		return in, errors.Wrap(err, "decode old checkpoint")
	}
	in.checkpointSHA = hexDigest(data)
	if err := in.validateCheckpoint(opts.captureSnapshot); err != nil {
		return in, err
	}
	if opts.writerEvidence != "" {
		in.writerSHA, err = loadWriterEvidence(opts.writerEvidence, manifest)
	}
	return in, err
}

func loadCandidateManifest(path string) (captureManifest, error) {
	var result captureManifest
	data, err := readSmallFile(path)
	if err != nil {
		return result, err
	}
	if err := json.Unmarshal(data, &result); err != nil {
		return result, errors.Wrap(err, "decode candidate manifest")
	}
	digest, err := hex.DecodeString(result.SHA)
	if err != nil || len(digest) != sha256.Size || result.Snapshot == "" {
		return result, errors.New("candidate manifest needs a SHA-256 and source snapshot name")
	}
	result.SHA = hex.EncodeToString(digest)
	return result, nil
}

func loadWriterEvidence(path string, manifest captureManifest) (string, error) {
	data, err := readSmallFile(path)
	if err != nil {
		return "", err
	}
	var evidence writerEvidence
	if err := json.Unmarshal(data, &evidence); err != nil {
		return "", errors.Wrap(err, "decode legacy writer evidence")
	}
	if evidence.Snapshot != manifest.Snapshot || evidence.CandidateSHA != manifest.SHA ||
		!evidence.LegacyRedisWriterOnly || strings.TrimSpace(evidence.Source) == "" {
		return "", errors.New("writer evidence does not establish Redis ownership for the captured candidate list")
	}
	return hexDigest(data), nil
}

func (in inputs) validateCheckpoint(snapshot string) error {
	if in.Cursor > in.Count || in.CandidateSHA != "" && in.CandidateSHA != in.SHA {
		return errors.New("checkpoint cursor or candidate hash does not match manifest")
	}
	remaining := in.Cursor
	for _, count := range [...]uint64{in.Deleted, in.Protected, in.Updated, in.Absent} {
		if count > remaining {
			return errors.New("checkpoint counts exceed cursor")
		}
		remaining -= count
	}
	if remaining != 0 {
		return errors.New("checkpoint counts do not account for the cursor")
	}
	if snapshot != "" && snapshot != in.Snapshot {
		return errors.New("capture DB snapshot name does not match candidate manifest")
	}
	return nil
}

func hexDigest(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func readSmallFile(path string) ([]byte, error) {
	return readBoundedFile(path, maxMetadataBytes)
}

func readBoundedFile(path string, maxBytes int) (_ []byte, err error) {
	file, err := os.Open(path) // #nosec G703 -- The operator selects this local input file.
	if err != nil {
		return nil, errors.WithStack(err)
	}
	defer func() { err = errors.Join(err, file.Close()) }()
	data, err := io.ReadAll(io.LimitReader(file, int64(maxBytes)+1))
	if err != nil {
		return nil, errors.WithStack(err)
	}
	if len(data) == 0 || len(data) > maxBytes {
		return nil, errors.Errorf("metadata file %q is empty or exceeds size limit", path)
	}
	return data, nil
}

func scanCandidates(ctx context.Context, path string, input inputs, visit func(uint64, []byte) error) (err error) {
	file, err := os.Open(path)
	if err != nil {
		return errors.WithStack(err)
	}
	defer func() { err = errors.Join(err, file.Close()) }()
	data, err := gzip.NewReader(file)
	if err != nil {
		return errors.WithStack(err)
	}
	defer func() { err = errors.Join(err, data.Close()) }()
	sum := sha256.New()
	reader := bufio.NewReaderSize(io.TeeReader(data, sum), maxCandidateLineBytes)
	count, err := scanCandidateLines(ctx, reader, visit)
	if err != nil {
		return err
	}
	if count != input.Count || hex.EncodeToString(sum.Sum(nil)) != input.SHA {
		return errors.New("candidate count or expanded SHA-256 does not match manifest")
	}
	return nil
}

func scanCandidateLines(ctx context.Context, reader *bufio.Reader, visit func(uint64, []byte) error) (uint64, error) {
	var count uint64
	for {
		if err := ctx.Err(); err != nil {
			return count, errors.WithStack(err)
		}
		line, err := reader.ReadSlice('\n')
		if errors.Is(err, io.EOF) && len(line) == 0 {
			return count, nil
		}
		if err != nil {
			return count, errors.Wrapf(err, "read candidate line %d", count+1)
		}
		count++
		if visit != nil {
			if err := visit(count, line[:len(line)-1]); err != nil {
				return count, err
			}
		}
	}
}
