package kv

import (
	"bytes"
	"context"

	pb "github.com/bootjp/elastickv/proto"
	"github.com/cockroachdb/errors"
)

// readRawScanPages keeps the original route fence and read timestamp while an
// internal caller consumes enough pages to satisfy its own collection limit.
// The request is owned by this helper and is not reused by its caller.
func readRawScanPages(ctx context.Context, client pb.RawKVClient, req *pb.RawScanAtRequest) (*pb.RawScanAtResponse, error) {
	maxPage := int64(DefaultRawKVScanLimit)
	remaining := req.GetLimit()
	if remaining <= 0 {
		page, err := client.RawScanAt(ctx, req)
		return page, errors.WithStack(err)
	}

	out := &pb.RawScanAtResponse{}
	for remaining > 0 {
		req.Limit = min(remaining, maxPage)
		page, err := client.RawScanAt(ctx, req)
		if err != nil {
			receiverLimit, ok := rawKVScanLimitFromError(err)
			if !ok || receiverLimit >= req.Limit {
				return nil, errors.WithStack(err)
			}
			maxPage = receiverLimit
			continue
		}
		count, hasNext, err := appendRawScanPage(out, page, req.Limit)
		if err != nil {
			return nil, err
		}
		remaining -= count
		if remaining == 0 || !hasNext || !advanceRawScanPage(req, out.Kv[len(out.Kv)-1].GetKey()) {
			break
		}
	}
	return out, nil
}

func appendRawScanPage(out, page *pb.RawScanAtResponse, limit int64) (int64, bool, error) {
	rows := page.GetKv()
	count := int64(len(rows))
	if count > limit {
		return 0, false, errors.New("peer returned more rows than the scan page limit")
	}
	hasNext := count == limit
	if page != nil && page.HasNext != nil {
		hasNext = page.GetHasNext()
	}
	if hasNext && count == 0 {
		return 0, false, errors.New("peer returned an empty scan page with a continuation")
	}
	out.Kv = append(out.Kv, rows...)
	if page != nil {
		out.HasNext = page.HasNext
	}
	return count, hasNext, nil
}

func advanceRawScanPage(req *pb.RawScanAtRequest, last []byte) bool {
	if req.GetReverse() {
		if bytes.Compare(last, req.GetStartKey()) <= 0 {
			return false
		}
		req.EndKey = last
		return true
	}
	req.StartKey = nextScanCursor(last)
	return len(req.GetEndKey()) == 0 || bytes.Compare(req.GetStartKey(), req.GetEndKey()) < 0
}
