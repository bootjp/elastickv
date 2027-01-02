package adapter

import (
	"context"
	"math"
	"strconv"
	"time"

	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
	"github.com/tidwall/redcon"
)

// The value may be empty. Absence, a plain string, an HLL and a collection
// have different conditional, GETDEL and INCR behavior.
type computeValue struct {
	exists, plain, collection bool
	value                     []byte
	expiry                    *time.Time
}

func (p redisProjection) currentValue(ctx context.Context, key []byte) (computeValue, error) {
	now := redisExpiryInstant(ctx)
	v, ttl, err := readRedisStringWith(ctx, key, p.lookup)
	if err == nil {
		return computeValue{exists: true, plain: true, value: v, expiry: ttl}, nil
	}
	if !errors.Is(err, store.ErrKeyNotFound) {
		return computeValue{}, err
	}
	if p.has(redisHLLKey(key)) {
		return p.currentHLL(key, now)
	}
	live, ttl, err := p.liveCollection(key, now)
	if err != nil || !live {
		return computeValue{}, err
	}
	return computeValue{exists: true, collection: true, expiry: ttl}, nil
}

func (p redisProjection) currentHLL(key []byte, now time.Time) (computeValue, error) {
	raw, err := p.lookup(redisHLLKey(key))
	if err != nil {
		return computeValue{}, err
	}
	_, ttl, embedded, err := decodeRedisHLL(raw)
	if err == nil && !embedded && !isNewRedisHLLFormat(raw) {
		ttl, err = readLegacyTTLWith(key, p.lookup)
	}
	if err != nil || (ttl != nil && !ttl.After(now)) {
		return computeValue{}, err
	}
	return computeValue{exists: true, expiry: ttl}, nil
}

func (p redisProjection) decide(ctx context.Context, name string, args [][]byte) redisDecision {
	current, err := p.currentValue(ctx, args[1])
	if err != nil {
		return keepComputeValue(redcon.AppendError(nil, "ERR invalid stored value"))
	}
	switch name {
	case cmdDel, cmdGetDel:
		return current.remove(name)
	case cmdIncr:
		return current.increment()
	default:
		return current.set(name, args, redisExpiryInstant(ctx))
	}
}

func keepComputeValue(reply []byte) redisDecision {
	return redisDecision{decision: &pb.ComputeDecision{Kind: pb.ComputeDecision_KEEP}, reply: reply}
}

func replaceComputeValue(value []byte, ttl *time.Time, reply []byte) redisDecision {
	d := &pb.ComputeDecision{Kind: pb.ComputeDecision_REPLACE, Record: encodeRedisStr(value, ttl)}
	if ttl != nil {
		d.ExpiryIndex = encodeRedisTTL(*ttl)
		d.ValidBeforeMillis = ttl.UnixMilli()
	}
	return redisDecision{decision: d, reply: reply}
}

func (v computeValue) remove(name string) redisDecision {
	reply := redcon.AppendInt(nil, 1)
	if name == cmdGetDel {
		if v.collection {
			return keepComputeValue(redcon.AppendError(nil, wrongTypeMessage))
		}
		if !v.plain {
			return keepComputeValue(redcon.AppendNull(nil))
		}
		reply = redcon.AppendBulk(nil, v.value)
	} else if !v.exists {
		return keepComputeValue(redcon.AppendInt(nil, 0))
	}
	d := &pb.ComputeDecision{Kind: pb.ComputeDecision_ERASE}
	if v.expiry != nil {
		d.ValidBeforeMillis = v.expiry.UnixMilli()
	}
	return redisDecision{decision: d, reply: reply}
}

func (v computeValue) increment() redisDecision {
	if v.collection {
		return keepComputeValue(redcon.AppendError(nil, wrongTypeMessage))
	}
	var n int64
	if v.exists {
		var ok bool
		n, ok = parseRedisIncrValue(v.value)
		if !ok {
			return keepComputeValue(redcon.AppendError(nil, integerValueErrorResult().err.Error()))
		}
	}
	if n == math.MaxInt64 {
		return keepComputeValue(redcon.AppendError(nil, incrOverflowResult().err.Error()))
	}
	n++
	return replaceComputeValue(strconv.AppendInt(nil, n, redisReplyDecimalBase), v.expiry, redcon.AppendInt(nil, n))
}

func computeSetValue(name string, args [][]byte) []byte {
	switch name {
	case cmdSet, cmdSetNX:
		return args[2]
	case cmdSetEx:
		return args[3]
	default:
		return nil
	}
}

func computeSetOptions(name string, args [][]byte, now time.Time) (redisSetOptions, error) {
	switch name {
	case cmdSetNX:
		return redisSetOptions{missingCond: true}, nil
	case cmdSetEx:
		seconds, err := strconv.ParseInt(string(args[2]), 10, 64)
		if err != nil || !validRedisTTL(seconds, time.Second) {
			return redisSetOptions{}, errors.New("ERR invalid expire time in 'setex' command")
		}
		ttl := now.Add(time.Duration(seconds) * time.Second)
		return redisSetOptions{ttl: &ttl}, nil
	default:
		return parseRedisSetOptions(args[3:], now)
	}
}

func (v computeValue) set(name string, args [][]byte, now time.Time) redisDecision {
	opts, err := computeSetOptions(name, args, now)
	if err != nil {
		return keepComputeValue(redcon.AppendError(nil, err.Error()))
	}
	if !opts.allows(v.exists) {
		if name == cmdSetNX {
			return keepComputeValue(redcon.AppendInt(nil, 0))
		}
		return keepComputeValue(redcon.AppendNull(nil))
	}
	if opts.returnOld && v.collection {
		return keepComputeValue(redcon.AppendError(nil, wrongTypeMessage))
	}
	// A final clock sample cannot cover a delay during consensus. A successful
	// conditional replacement must not resurrect the old value past its expiry.
	// The new deadline, when present, is thus also the earliest applicable one.
	if v.extendsConditionalExpiry(opts) {
		return keepComputeValue(redcon.AppendError(nil, "ERR conditional write cannot extend or remove an active expiry"))
	}
	return replaceComputeValue(computeSetValue(name, args), opts.ttl, v.setReply(name, opts))
}

func (v computeValue) extendsConditionalExpiry(opts redisSetOptions) bool {
	return v.expiry != nil && (opts.existsCond || opts.returnOld) && (opts.ttl == nil || opts.ttl.After(*v.expiry))
}

func (v computeValue) setReply(name string, opts redisSetOptions) []byte {
	switch {
	case name == cmdSetNX:
		return redcon.AppendInt(nil, 1)
	case !opts.returnOld:
		return redcon.AppendString(nil, "OK")
	case v.plain:
		return redcon.AppendBulk(nil, v.value)
	default:
		return redcon.AppendNull(nil)
	}
}
