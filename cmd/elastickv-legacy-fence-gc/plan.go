package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"os"
	"path/filepath"

	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
	"google.golang.org/protobuf/proto"
)

const planVersion = 1

type planHeader struct {
	Version        uint64
	Group          uint64
	Snapshot       string
	CandidateSHA   string
	CheckpointSHA  string
	WriterSHA      string
	Cursor         uint64
	EndLine        uint64
	CaptureIndex   uint64
	CaptureThrough uint64
}

type planRow struct {
	Line     uint64
	Key      []byte
	CommitTS uint64
}

type inspectionBatch struct {
	first uint64
	rows  []*pb.LegacyRedisFenceVersion
}

func dryRun(ctx context.Context, client fenceClient, opts options, in inputs) (result summary, err error) {
	result = baseSummary("dry-run", in)
	header := planHeader{Version: planVersion, Group: opts.group, Snapshot: in.Snapshot,
		CandidateSHA: in.SHA, CheckpointSHA: in.checkpointSHA, WriterSHA: in.writerSHA, Cursor: in.Cursor, EndLine: in.Count}
	if opts.limit != 0 {
		header.EndLine = in.Cursor + min(in.Count-in.Cursor, opts.limit)
	}
	var capture *store.RedisFenceCapture
	if opts.capture != "" {
		capture, err = store.OpenRedisFenceCapture(opts.capture)
		if err != nil {
			return result, errors.Wrap(err, "open capture database")
		}
		defer func() { err = errors.Join(err, capture.Close()) }()
		header.CaptureIndex, header.CaptureThrough = capture.AppliedIndex, capture.Through
		result.CaptureIndex, result.CaptureThrough = header.CaptureIndex, header.CaptureThrough
	}
	return writeDryRunPlan(ctx, client, opts, in, header, capture, result)
}

func writeDryRunPlan(ctx context.Context, client fenceClient, opts options, in inputs, header planHeader,
	capture *store.RedisFenceCapture, result summary,
) (summary, error) {
	if opts.plan == "" {
		err := inspectCandidates(ctx, client, opts, in, header, capture, nil, &result)
		return result, err
	}
	tmp, err := os.CreateTemp(filepath.Dir(opts.plan), ".legacy-fence-plan-*")
	if err != nil {
		return result, errors.WithStack(err)
	}
	defer func() { _ = os.Remove(tmp.Name()) }()
	defer func() { _ = tmp.Close() }()
	sum := sha256.New()
	w := bufio.NewWriter(io.MultiWriter(tmp, sum))
	encoder := json.NewEncoder(w)
	if err := encoder.Encode(header); err != nil {
		return result, errors.WithStack(err)
	}
	if err := inspectCandidates(ctx, client, opts, in, header, capture, encoder, &result); err != nil {
		return result, err
	}
	if err := errors.Join(w.Flush(), tmp.Sync(), tmp.Close()); err != nil {
		return result, errors.WithStack(err)
	}
	// Publish only after the full candidate stream matched the manifest.
	if err := os.Link(tmp.Name(), opts.plan); err != nil {
		return result, errors.Wrap(err, "publish new plan")
	}
	result.PlanSHA = hex.EncodeToString(sum.Sum(nil))
	return result, nil
}

func inspectCandidates(ctx context.Context, client fenceClient, opts options, in inputs, header planHeader,
	capture *store.RedisFenceCapture, encoder *json.Encoder, result *summary,
) error {
	var batch inspectionBatch
	flush := func() error {
		err := inspectBatch(ctx, client, opts.rate, header, batch, encoder, result)
		batch = inspectionBatch{}
		return err
	}
	return scanCandidates(ctx, opts.candidates, in, func(line uint64, raw []byte) error {
		if line <= header.Cursor || line > header.EndLine {
			return nil
		}
		if len(batch.rows) == 0 {
			batch.first = line
		}
		key, err := hex.DecodeString(string(raw))
		if err != nil || len(key) > store.MaxLegacyRedisFenceKeyBytes {
			key = nil
		}
		version := uint64(0)
		if capture != nil {
			version, err = capture.Version(ctx, key)
			if err != nil {
				return errors.Wrapf(err, "read captured version for line %d", line)
			}
		}
		batch.rows = append(batch.rows, &pb.LegacyRedisFenceVersion{Key: key, CommitTs: version})
		if len(batch.rows) == batchSize || line == header.EndLine {
			return flush()
		}
		return nil
	})
}

func inspectBatch(ctx context.Context, client fenceClient, rate int, header planHeader, batch inspectionBatch,
	encoder *json.Encoder, result *summary,
) error {
	if err := waitRate(ctx, len(batch.rows), rate); err != nil {
		return err
	}
	response, err := client.inspect(ctx, &pb.InspectLegacyRedisFencesRequest{GroupId: header.Group,
		CaptureAppliedIndex: header.CaptureIndex, CaptureThrough: header.CaptureThrough, Candidates: batch.rows})
	if err != nil {
		return err
	}
	if len(response.GetObservations()) != len(batch.rows) {
		return errors.New("inspection response did not cover the input batch")
	}
	for i, obs := range response.GetObservations() {
		row := planRow{Line: batch.first + uint64(i), Key: batch.rows[i].GetKey(), CommitTS: obs.GetCommitTs()}
		verdict := store.LegacyRedisFenceVerdict(obs.GetDisposition())
		if err := recordObservation(header, row, batch.rows[i].GetCommitTs(), verdict, encoder, result); err != nil {
			return err
		}
	}
	return nil
}

func recordObservation(header planHeader, row planRow, captured uint64, verdict store.LegacyRedisFenceVerdict,
	encoder *json.Encoder, result *summary,
) error {
	if verdict == store.LegacyRedisFenceEligible {
		if header.WriterSHA == "" || header.CaptureIndex == 0 || row.CommitTS == 0 || row.CommitTS != captured {
			verdict = store.LegacyRedisFenceUnknown
		} else if encoder != nil {
			if err := encoder.Encode(row); err != nil {
				return errors.WithStack(err)
			}
		}
	}
	result.observe(verdict)
	return nil
}

func baseSummary(mode string, in inputs) summary {
	return summary{Mode: mode, CandidateSHA256: in.SHA, CheckpointSHA: in.checkpointSHA,
		Checkpoint: in.Cursor, Remaining: in.Count - in.Cursor}
}

func applyPlan(ctx context.Context, client fenceClient, opts options, in inputs) (result summary, err error) {
	result = baseSummary("apply", in)
	file, digest, err := spoolReviewedPlan(opts.plan, opts.planSHA)
	if err != nil {
		return result, err
	}
	defer func() { err = errors.Join(err, file.Close()) }()
	defer func() { _ = os.Remove(file.Name()) }()
	header, rowCount, err := verifyPlan(ctx, file, opts, in)
	if err != nil {
		return result, err
	}
	result.PlanSHA = hex.EncodeToString(digest)
	result.CaptureIndex, result.CaptureThrough = header.CaptureIndex, header.CaptureThrough
	result.Examined, result.Eligible = header.EndLine-header.Cursor, rowCount
	if rowCount == 0 {
		return result, nil
	}
	receipt, err := executePlan(ctx, client, file, opts, header, digest, rowCount)
	if err != nil {
		return result, err
	}
	result.Acknowledged = receipt.GetNext()
	result.Retired = receipt.GetRetired()
	result.SkippedAtApply = receipt.GetSkipped()
	return result, nil
}

// Read and hash a private copy before sending any mutation. An in-place edit
// to the operator's file cannot change the bytes used after verification.
func spoolReviewedPlan(path, expected string) (_ *os.File, digest []byte, err error) {
	want, err := hex.DecodeString(expected)
	if err != nil || len(want) != sha256.Size {
		return nil, nil, errors.New("invalid --plan-sha256")
	}
	input, err := os.Open(path)
	if err != nil {
		return nil, nil, errors.WithStack(err)
	}
	defer func() { _ = input.Close() }()
	file, err := os.CreateTemp("", "elastickv-legacy-fence-plan-*")
	if err != nil {
		return nil, nil, errors.WithStack(err)
	}
	defer func() {
		if err != nil {
			_ = file.Close()
			_ = os.Remove(file.Name())
		}
	}()
	sum := sha256.New()
	if _, err := io.Copy(io.MultiWriter(file, sum), input); err != nil {
		return nil, nil, errors.WithStack(err)
	}
	digest = sum.Sum(nil)
	if !bytes.Equal(digest, want) {
		return nil, nil, errors.New("plan SHA-256 differs from the reviewed digest")
	}
	return file, digest, nil
}

func openPlan(file *os.File) (*json.Decoder, planHeader, error) {
	var header planHeader
	if _, err := file.Seek(0, io.SeekStart); err != nil {
		return nil, header, errors.WithStack(err)
	}
	decoder := json.NewDecoder(bufio.NewReader(file))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&header); err != nil {
		return nil, header, errors.Wrap(err, "decode plan header")
	}
	return decoder, header, nil
}

func verifyPlan(ctx context.Context, file *os.File, opts options, in inputs) (planHeader, uint64, error) {
	decoder, header, err := openPlan(file)
	if err != nil {
		return header, 0, err
	}
	if !header.matches(in, opts.group) {
		return header, 0, errors.New("plan does not match the capture manifest, checkpoint, writer evidence or target group")
	}
	rows, err := matchPlanRows(ctx, decoder, opts.candidates, in, header)
	return header, rows, err
}

func (h planHeader) matches(in inputs, group uint64) bool {
	return h.Version == planVersion && h.Group == group && h.Snapshot == in.Snapshot &&
		h.CandidateSHA == in.SHA && h.CheckpointSHA == in.checkpointSHA && h.WriterSHA == in.writerSHA &&
		h.Cursor == in.Cursor && h.EndLine >= h.Cursor && h.EndLine <= in.Count
}

func (h planHeader) hasCaptureEvidence() bool {
	return h.WriterSHA != "" && h.CaptureIndex != 0 && h.CaptureThrough != 0
}

func readPlanRow(decoder *json.Decoder) (planRow, error) {
	var row planRow
	err := decoder.Decode(&row)
	if errors.Is(err, io.EOF) {
		return planRow{}, nil
	}
	if err != nil {
		return row, errors.Wrap(err, "decode plan row")
	}
	if row.Line == 0 {
		return row, errors.New("plan row must name a one-based candidate line")
	}
	return row, nil
}

func matchPlanRows(ctx context.Context, decoder *json.Decoder, candidates string, in inputs, header planHeader) (uint64, error) {
	row, err := readPlanRow(decoder)
	if err != nil {
		return 0, err
	}
	if row.Line != 0 && !header.hasCaptureEvidence() {
		return 0, errors.New("plan lacks capture-time or writer evidence")
	}
	var count uint64
	err = scanCandidates(ctx, candidates, in, func(line uint64, raw []byte) error {
		if row.Line == 0 || line < row.Line {
			return nil
		}
		if err := row.checkCandidate(header, line, raw); err != nil {
			return err
		}
		count++
		var err error
		row, err = readPlanRow(decoder)
		return err
	})
	if err != nil {
		return 0, err
	}
	if row.Line != 0 {
		return 0, errors.New("plan extends beyond the verified candidate file")
	}
	return count, nil
}

func (r planRow) checkCandidate(h planHeader, line uint64, raw []byte) error {
	if r.Line <= h.Cursor || r.Line > h.EndLine || r.Line != line ||
		r.CommitTS == 0 || r.CommitTS > h.CaptureThrough || len(r.Key) == 0 || len(r.Key) > store.MaxLegacyRedisFenceKeyBytes {
		return errors.New("plan row is outside the verified candidate range or capture boundary")
	}
	key, err := hex.DecodeString(string(raw))
	if err != nil || !bytes.Equal(key, r.Key) {
		return errors.New("plan row does not match the original candidate line")
	}
	return nil
}

func executePlan(ctx context.Context, client fenceClient, file *os.File, opts options, header planHeader,
	digest []byte, rowCount uint64,
) (*pb.LegacyRedisFenceReceipt, error) {
	decoder, _, err := openPlan(file)
	if err != nil {
		return nil, err
	}
	receipt, err := client.progress(ctx, header.Group, digest)
	if err != nil {
		return nil, err
	}
	if !validPlanReceipt(receipt, rowCount) {
		return nil, errors.New("replicated receipt does not match this plan")
	}
	if err := seekPlanReceipt(decoder, header, digest, receipt); err != nil {
		return nil, err
	}
	return runPlanBatches(ctx, client, decoder, opts, header, digest, rowCount, receipt)
}

func validPlanReceipt(receipt *pb.LegacyRedisFenceReceipt, rowCount uint64) bool {
	next := receipt.GetNext()
	return next <= rowCount && (next == rowCount || next%batchSize == 0) &&
		receipt.GetRetired() <= next && receipt.GetSkipped() == next-receipt.GetRetired()
}

func runPlanBatches(ctx context.Context, client fenceClient, decoder *json.Decoder, opts options, header planHeader,
	digest []byte, rowCount uint64, receipt *pb.LegacyRedisFenceReceipt,
) (*pb.LegacyRedisFenceReceipt, error) {
	next := receipt.GetNext()
	for batch := uint64(0); next < rowCount && (opts.maxBatches == 0 || batch < opts.maxBatches); batch++ {
		request, err := readApplyBatch(decoder, header, digest, next, min(next+batchSize, rowCount))
		if err != nil {
			return nil, err
		}
		if err := waitRate(ctx, len(request.GetCandidates()), opts.rate); err != nil {
			return nil, err
		}
		receipt, err = applyWithReceipt(ctx, client, request)
		if err != nil {
			return nil, err
		}
		next = receipt.GetNext()
	}
	return receipt, nil
}

func seekPlanReceipt(decoder *json.Decoder, header planHeader, plan []byte, receipt *pb.LegacyRedisFenceReceipt) error {
	next := receipt.GetNext()
	if next == 0 {
		return nil
	}
	start := ((next - 1) / batchSize) * batchSize
	for range start {
		if err := decoder.Decode(new(planRow)); err != nil {
			return errors.WithStack(err)
		}
	}
	request, err := readApplyBatch(decoder, header, plan, start, next)
	if err != nil {
		return err
	}
	digest, err := applyRequestDigest(request)
	if err != nil {
		return err
	}
	if !receiptMatches(request, receipt, digest) {
		return errors.New("replicated receipt is for a different plan batch")
	}
	return nil
}

func readApplyBatch(decoder *json.Decoder, header planHeader, digest []byte, start, end uint64) (*pb.ApplyLegacyRedisFencesRequest, error) {
	request := &pb.ApplyLegacyRedisFencesRequest{GroupId: header.Group, CaptureAppliedIndex: header.CaptureIndex,
		CaptureThrough: header.CaptureThrough, PlanSha256: digest, Start: start, End: end}
	for range end - start {
		var row planRow
		if err := decoder.Decode(&row); err != nil {
			return nil, errors.WithStack(err)
		}
		request.Candidates = append(request.Candidates, &pb.LegacyRedisFenceVersion{Key: row.Key, CommitTs: row.CommitTS})
	}
	return request, nil
}

func applyWithReceipt(ctx context.Context, client fenceClient, request *pb.ApplyLegacyRedisFencesRequest) (*pb.LegacyRedisFenceReceipt, error) {
	digest, err := applyRequestDigest(request)
	if err != nil {
		return nil, err
	}
	receipt, applyErr := client.apply(ctx, request)
	if applyErr == nil && receiptMatches(request, receipt, digest) {
		return receipt, nil
	}
	// No other proposal is sent until a leader has reconciled this request.
	receipt, err = client.progress(ctx, request.GetGroupId(), request.GetPlanSha256())
	if err != nil {
		return nil, errors.Wrap(errors.Join(applyErr, err), "outcome unresolved; resume the same plan")
	}
	if receiptMatches(request, receipt, digest) {
		return receipt, nil
	}
	if receipt.GetNext() == request.GetStart() {
		return nil, errors.Wrap(errors.Join(applyErr, errors.New("batch not acknowledged")), "cursor unchanged; resume the same plan")
	}
	return nil, errors.Wrap(errors.Join(applyErr, errors.New("unexpected replicated cursor or request digest")), "resume the same plan")
}

func applyRequestDigest(request *pb.ApplyLegacyRedisFencesRequest) ([sha256.Size]byte, error) {
	wire, err := (proto.MarshalOptions{Deterministic: true}).Marshal(request)
	if err != nil {
		return [sha256.Size]byte{}, errors.WithStack(err)
	}
	return sha256.Sum256(wire), nil
}

func receiptMatches(request *pb.ApplyLegacyRedisFencesRequest, receipt *pb.LegacyRedisFenceReceipt, digest [sha256.Size]byte) bool {
	return receipt.GetNext() == request.GetEnd() &&
		receipt.GetRetired() <= receipt.GetNext() && receipt.GetSkipped() == receipt.GetNext()-receipt.GetRetired() &&
		bytes.Equal(receipt.GetRequestSha256(), digest[:])
}
