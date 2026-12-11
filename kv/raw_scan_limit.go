package kv

import (
	"fmt"
	"math"
	"os"
	"strconv"

	"github.com/cockroachdb/errors"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	DefaultRawKVScanLimit = 1024
	rawKVScanLimitEnv     = "ELASTICKV_SCAN_PAGE_LIMIT"
	rawKVScanLimitDomain  = "elastickv.rawkv"
	rawKVScanLimitReason  = "SCAN_PAGE_LIMIT_EXCEEDED"
)

// All RawKV receivers in this process enforce the limit loaded at startup.
var rawKVScanPageLimit = parseRawKVScanLimit(os.Getenv(rawKVScanLimitEnv))

func parseRawKVScanLimit(setting string) int64 {
	maxPage, err := strconv.ParseInt(setting, 10, 32)
	if err != nil || maxPage <= 0 {
		maxPage = DefaultRawKVScanLimit
	}
	// Leave room for the receiver to look ahead by one row.
	return min(maxPage, int64(math.MaxInt-1))
}

// RawKVScanLimit validates one page against the receiver's configured limit.
func RawKVScanLimit(requested int64) (int, error) {
	if requested < 0 {
		return 0, errors.WithStack(ErrInvalidRequest)
	}
	if requested > rawKVScanPageLimit {
		return 0, rawKVScanOversize(rawKVScanPageLimit)
	}
	return int(requested), nil
}

func rawKVScanOversize(maxPage int64) error {
	st := status.New(codes.InvalidArgument, fmt.Sprintf("RawKV scan page limit is %d rows", maxPage))
	withDetail, err := st.WithDetails(&errdetails.ErrorInfo{
		Domain: rawKVScanLimitDomain,
		Reason: rawKVScanLimitReason,
		Metadata: map[string]string{
			"max_rows": strconv.FormatInt(maxPage, 10),
		},
	})
	if err != nil {
		return errors.WithStack(st.Err())
	}
	return errors.WithStack(withDetail.Err())
}

func rawKVScanLimitFromError(err error) (int64, bool) {
	st := status.Convert(err)
	if st.Code() != codes.InvalidArgument {
		return 0, false
	}
	for _, detail := range st.Details() {
		info, ok := detail.(*errdetails.ErrorInfo)
		if !ok || info.GetDomain() != rawKVScanLimitDomain || info.GetReason() != rawKVScanLimitReason {
			continue
		}
		maxPage, parseErr := strconv.ParseInt(info.GetMetadata()["max_rows"], 10, 32)
		return maxPage, parseErr == nil && maxPage > 0
	}
	return 0, false
}
