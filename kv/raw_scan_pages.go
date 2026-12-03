package kv

import (
	"bytes"
	"context"

	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
)

// readRawScanPages keeps the original route fence and read timestamp while an
// internal caller consumes enough pages to satisfy its own collection limit.
// The request is owned by this helper and is not reused by its caller.
func readRawScanPages(ctx context.Context, client pb.RawKVClient, req *pb.RawScanAtRequest) (*pb.RawScanAtResponse, error) {
	maxPage := int64(store.ScanPageLimit())
	remaining := req.GetLimit()
	if remaining <= maxPage {
		page, err := client.RawScanAt(ctx, req)
		return page, errors.WithStack(err)
	}

	out := &pb.RawScanAtResponse{}
	for remaining > 0 {
		req.Limit = min(remaining, maxPage)
		page, err := client.RawScanAt(ctx, req)
		if err != nil {
			return nil, errors.WithStack(err)
		}
		rows := page.GetKv()
		rowCount := int64(len(rows))
		if rowCount > req.GetLimit() {
			return nil, errors.New("peer returned more rows than the scan page limit")
		}
		out.Kv = append(out.Kv, rows...)
		if rowCount < req.GetLimit() {
			break
		}
		remaining -= req.Limit
		if remaining == 0 || !advanceRawScanPage(req, rows[len(rows)-1].GetKey()) {
			break
		}
	}
	return out, nil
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
	return req.GetEndKey() == nil || bytes.Compare(req.GetStartKey(), req.GetEndKey()) < 0
}
