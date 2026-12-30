package adapter

import (
	"bytes"
	"context"
	"io"
	"maps"
	"net/http"
	"sort"
	"strings"
	"time"

	"github.com/bootjp/elastickv/kv"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
	json "github.com/goccy/go-json"
)

type updateItemInput struct {
	TableName                 string                    `json:"TableName"`
	Key                       map[string]attributeValue `json:"Key"`
	UpdateExpression          string                    `json:"UpdateExpression"`
	ConditionExpression       string                    `json:"ConditionExpression"`
	ExpressionAttributeNames  map[string]string         `json:"ExpressionAttributeNames"`
	ExpressionAttributeValues map[string]attributeValue `json:"ExpressionAttributeValues"`
	ReturnValues              string                    `json:"ReturnValues"`
}

type putItemInput struct {
	TableName                 string                    `json:"TableName"`
	Item                      map[string]attributeValue `json:"Item"`
	ConditionExpression       string                    `json:"ConditionExpression"`
	ExpressionAttributeNames  map[string]string         `json:"ExpressionAttributeNames"`
	ExpressionAttributeValues map[string]attributeValue `json:"ExpressionAttributeValues"`
	ReturnValues              string                    `json:"ReturnValues"`
	adminPathKey              map[string]AdminAttributeValue
	checkAdminPathKey         bool
}

type deleteItemInput struct {
	TableName                 string                    `json:"TableName"`
	Key                       map[string]attributeValue `json:"Key"`
	ConditionExpression       string                    `json:"ConditionExpression"`
	ExpressionAttributeNames  map[string]string         `json:"ExpressionAttributeNames"`
	ExpressionAttributeValues map[string]attributeValue `json:"ExpressionAttributeValues"`
	ReturnValues              string                    `json:"ReturnValues"`
}

func (d *DynamoDBServer) putItem(w http.ResponseWriter, r *http.Request) {
	in, err := decodePutItemInput(maxDynamoBodyReader(w, r))
	if err != nil {
		writeDynamoErrorFromErr(w, err)
		return
	}
	if err := d.ensureLegacyTableMigration(r.Context(), in.TableName); err != nil {
		writeDynamoErrorFromErr(w, err)
		return
	}
	unlock, err := d.lockItemForWrite(r.Context(), in.TableName, in.Item)
	if err != nil {
		writeDynamoErrorFromErr(w, err)
		return
	}
	defer unlock()
	plan, err := d.putItemWithRetry(r.Context(), in)
	if err != nil {
		writeDynamoErrorFromErr(w, err)
		return
	}
	d.observeWrittenItems(r.Context(), in.TableName, 1)
	resp := map[string]any{}
	if attrs := putItemReturnAttributes(in.ReturnValues, plan.current); len(attrs) > 0 {
		resp["Attributes"] = attrs
	}
	writeDynamoJSON(w, resp)
}

func decodePutItemInput(bodyReader io.Reader) (putItemInput, error) {
	body, err := io.ReadAll(bodyReader)
	if err != nil {
		return putItemInput{}, newDynamoAPIError(http.StatusBadRequest, dynamoErrValidation, err.Error())
	}
	var in putItemInput
	if err := json.Unmarshal(body, &in); err != nil {
		return putItemInput{}, newDynamoAPIError(http.StatusBadRequest, dynamoErrValidation, err.Error())
	}
	if strings.TrimSpace(in.TableName) == "" {
		return putItemInput{}, newDynamoAPIError(http.StatusBadRequest, dynamoErrValidation, "missing table name")
	}
	if err := validatePutItemReturnValues(in.ReturnValues); err != nil {
		return putItemInput{}, err
	}
	return in, nil
}

func validatePutItemReturnValues(returnValues string) error {
	switch strings.TrimSpace(returnValues) {
	case "", dynamoReturnValueNone, dynamoReturnValueAllOld:
		return nil
	default:
		return newDynamoAPIError(http.StatusBadRequest, dynamoErrValidation, "unsupported ReturnValues")
	}
}

func (d *DynamoDBServer) putItemWithRetry(ctx context.Context, in putItemInput) (*itemWritePlan, error) {
	return d.retryItemWriteWithGeneration(
		ctx,
		in.TableName,
		in.Item,
		"put item retry attempts exhausted",
		func(readTS uint64) (*itemWritePlan, error) {
			return d.preparePutItemWrite(ctx, in, readTS)
		},
	)
}

type itemWritePlan struct {
	req        *kv.OperationGroup[kv.OP]
	generation uint64
	cleanup    [][]byte
	current    map[string]attributeValue
	next       map[string]attributeValue
}

func (d *DynamoDBServer) retryItemWriteWithGeneration(
	ctx context.Context,
	tableName string,
	attrs map[string]attributeValue,
	exhaustedMessage string,
	prepare func(readTS uint64) (*itemWritePlan, error),
) (*itemWritePlan, error) {
	// Decide ownership for the prepared item, even on a follower. Only the
	// owning leader may issue a reusable timestamp. A remote owner receives
	// a single forwarded write and an ambiguous result must stop replanning.
	if d.onePhaseTxnDedup {
		return d.retryItemWriteWithGenerationDedup(ctx, tableName, attrs, exhaustedMessage, prepare)
	}
	return d.retryItemWriteWithGenerationLegacy(ctx, tableName, attrs, exhaustedMessage, prepare)
}

// retryItemWriteWithGenerationLegacy is the pre-dedup retry loop: it recomputes
// the write set from a fresh read on every retryable error. Only an
// explicit opt-out uses this path.
func (d *DynamoDBServer) retryItemWriteWithGenerationLegacy(
	ctx context.Context,
	tableName string,
	attrs map[string]attributeValue,
	exhaustedMessage string,
	prepare func(readTS uint64) (*itemWritePlan, error),
) (*itemWritePlan, error) {
	backoff := transactRetryInitialBackoff
	deadline := time.Now().Add(transactRetryMaxDuration)
	for range transactRetryMaxAttempts {
		readTimestamp, err := d.sealedItemReadTimestamp(ctx, tableName, attrs, "dynamodb item-write legacy: begin read timestamp")
		if err != nil {
			if !errors.Is(err, errDynamoSealGenerationChanged) {
				return nil, err
			}
			if err := waitRetryWithDeadline(ctx, deadline, backoff); err != nil {
				return nil, errors.WithStack(err)
			}
			backoff = nextTransactRetryBackoff(backoff)
			continue
		}
		plan, err := prepare(readTimestamp.Timestamp())
		if err != nil {
			return nil, err
		}
		if plan.req == nil {
			return plan, nil
		}
		retry, err := d.commitLegacyItemWritePlan(ctx, tableName, readTimestamp, plan)
		if err != nil {
			return nil, err
		}
		if !retry {
			return plan, nil
		}
		if err := waitRetryWithDeadline(ctx, deadline, backoff); err != nil {
			return nil, errors.WithStack(err)
		}
		backoff = nextTransactRetryBackoff(backoff)
	}
	return nil, newDynamoAPIError(http.StatusInternalServerError, dynamoErrInternal, exhaustedMessage)
}

func (d *DynamoDBServer) sealedItemReadTimestamp(ctx context.Context, tableName string, attrs map[string]attributeValue, label string) (kv.ReadTimestamp, error) {
	sealKey, generation, err := d.itemSealKey(ctx, tableName, attrs)
	if err != nil {
		return kv.ReadTimestamp{}, err
	}
	readTimestamp, err := d.beginTxnWriteTimestamp(ctx, label, [][]byte{sealKey})
	if err != nil {
		return kv.ReadTimestamp{}, errors.WithStack(err)
	}
	if err := d.verifySealedTableGeneration(ctx, tableName, generation, readTimestamp.Timestamp()); err != nil {
		return kv.ReadTimestamp{}, err
	}
	return readTimestamp, nil
}

func (d *DynamoDBServer) commitLegacyItemWritePlan(ctx context.Context, tableName string, readTimestamp kv.ReadTimestamp, plan *itemWritePlan) (bool, error) {
	plan.req.StartTS = readTimestamp.Timestamp()
	if err := d.commitItemWrite(ctx, readTimestamp, plan.req); err != nil {
		if isRetryableTransactWriteError(err) {
			return true, nil
		}
		return false, errors.WithStack(err)
	}
	return d.handleGenerationFenceResult(ctx, d.verifyTableGeneration(ctx, tableName, plan.generation), plan.cleanup)
}

// reusableItemWrite captures a dispatched single-item write attempt so a
// subsequent retry can REUSE its exact write set (the same Put/Del elems) under
// a fresh commit_ts and probe whether it already landed, instead of re-reading
// and recomputing the item. Recomputing is what duplicates a list_append under
// leadership churn: attempt 1 commits at C1 but returns a WriteConflict, the
// retry re-reads the now-larger list and appends again. Reuse + the FSM's
// exact-ts dedup probe close that. See option 2 in
// docs/design/2026_06_03_implemented_dynamodb_onephase_dedup.md.
type reusableItemWrite struct {
	// plan holds the reused OperationGroup (plan.req: Elems + fixed StartTS) and
	// the captured current/next item. The client-visible result
	// (updateItemReturnAttributes over current/next) is invariant across reuse
	// — the write set was built once from attempt 1's read — so plan is also the
	// correct value to return when the FSM dedup no-ops the apply (R1).
	plan *itemWritePlan
	// readTimestamp carries the Phase-D dispatch capability that validates the
	// reused StartTS. Retaining only the numeric StartTS would leave retries
	// unable to re-vouch the same applied read watermark.
	readTimestamp kv.ReadTimestamp
	// commitTS is the most recent dispatched commit_ts for this write set; the
	// next retry passes it as PrevCommitTS so the FSM probes exactly the attempt
	// that might have landed.
	commitTS uint64
	// A retry may have no-op'ed. Keep every candidate, including the
	// original dispatch, until we prove its outcome.
	candidates []uint64
}

// retryItemWriteWithGenerationDedup is the option-2 retry loop. The first
// attempt computes the write set from a fresh read; any retryable failure makes
// the next iteration REUSE that write set under a fresh commit_ts carrying
// prev_commit_ts, so the FSM no-ops if the prior attempt already landed. A fresh plan is legal only
// after a proven rejection or a fenced negative receipt and an OCC barrier.
func (d *DynamoDBServer) retryItemWriteWithGenerationDedup(
	ctx context.Context,
	tableName string,
	attrs map[string]attributeValue,
	exhaustedMessage string,
	prepare func(readTS uint64) (*itemWritePlan, error),
) (*itemWritePlan, error) {
	backoff := transactRetryInitialBackoff
	deadline := time.Now().Add(transactRetryMaxDuration)
	var pending *reusableItemWrite
	for range transactRetryMaxAttempts {
		var (
			plan *itemWritePlan
			err  error
		)
		if pending != nil {
			plan, pending, err = d.itemWriteReuseAttempt(ctx, tableName, pending)
		} else {
			plan, pending, err = d.itemWriteFirstAttempt(ctx, tableName, attrs, prepare)
		}
		if err != nil {
			// commitItemWrite already wraps dispatch errors; the attempt helpers
			// return them raw, so return raw here too (no double WithStack).
			if !isRetryableTransactWriteError(err) && !errors.Is(err, errDynamoSealGenerationChanged) {
				return nil, err
			}
		} else if plan != nil {
			return plan, nil
		}
		if waitErr := waitRetryWithDeadline(ctx, deadline, backoff); waitErr != nil {
			return nil, errors.WithStack(waitErr)
		}
		backoff = nextTransactRetryBackoff(backoff)
	}
	return nil, newDynamoAPIError(http.StatusInternalServerError, dynamoErrInternal, exhaustedMessage)
}

// itemWriteFirstAttempt runs the recompute branch of the dedup loop: a fresh
// read snapshot, an owner check, and a dispatch. On a retryable
// write error it returns a reusableItemWrite so the next iteration reuses this
// write set. Return shapes match itemWriteReuseAttempt (see
// retryItemWriteWithGenerationDedup).
func (d *DynamoDBServer) itemWriteFirstAttempt(
	ctx context.Context,
	tableName string,
	attrs map[string]attributeValue,
	prepare func(readTS uint64) (*itemWritePlan, error),
) (*itemWritePlan, *reusableItemWrite, error) {
	observed := d.itemAttemptRoute()
	readTimestamp, err := d.sealedItemReadTimestamp(ctx, tableName, attrs, "dynamodb item-write: begin read timestamp")
	if err != nil {
		return nil, nil, err
	}
	readTS := readTimestamp.Timestamp()
	plan, err := prepare(readTS)
	if err != nil {
		return nil, nil, err
	}
	if plan.req == nil {
		return plan, nil, nil
	}
	plan.req.StartTS = readTS
	legacy, err := d.prepareItemAttempt(ctx, plan.req, observed)
	if err != nil {
		return nil, nil, err
	}
	commitTS := plan.req.CommitTS
	if dispErr := d.commitItemWrite(ctx, readTimestamp, plan.req); dispErr != nil {
		if reconcileFirstItemFailure(legacy, commitTS, dispErr) {
			return d.resolveFirstItemFailure(ctx, tableName, plan, dispErr)
		}
		return itemWriteDispatchFailure(plan, readTimestamp, commitTS, legacy, dispErr)
	}
	return d.finishItemWriteAttempt(ctx, tableName, plan)
}

func reconcileFirstItemFailure(legacy bool, commitTS uint64, dispErr error) bool {
	return errors.Is(dispErr, kv.ErrTxnLocked) && kv.IsCertifiedOnePhaseConflict(dispErr) ||
		!legacy && (commitTS == 0 || errors.Is(dispErr, kv.ErrTransactionOutcomeUnknown))
}

// Reconcile both locally stamped and forwarded first attempts. Without a
// returned timestamp only the matching receipt can prove success.
func (d *DynamoDBServer) resolveFirstItemFailure(ctx context.Context, tableName string, plan *itemWritePlan, dispatchErr error) (*itemWritePlan, *reusableItemWrite, error) {
	// Only the initial dispatch has no earlier attempt that could have
	// succeeded. An indexed lock rejection therefore permits a fresh read.
	if (errors.Is(dispatchErr, kv.ErrTxnLocked) || errors.Is(dispatchErr, store.ErrWriteConflict)) && kv.IsCertifiedOnePhaseConflict(dispatchErr) {
		return nil, nil, dispatchErr
	}
	if !shouldPreserveTransactWriteAttempt(dispatchErr) && !errors.Is(dispatchErr, kv.ErrTransactionOutcomeUnknown) {
		return nil, nil, dispatchErr
	}
	var candidates []uint64
	if plan.req.CommitTS != 0 {
		candidates = []uint64{plan.req.CommitTS}
	}
	landed, err := kv.ResolveDynamoAttempt(ctx, d.store, plan.req, candidates)
	if err != nil || !landed || plan.req.ObservedRouteVersion != d.itemAttemptRoute() {
		return nil, nil, errors.Join(kv.ErrTransactionOutcomeUnknown, dispatchErr, err)
	}
	return d.finishItemWriteAttempt(ctx, tableName, plan)
}

// Choose the format once using the actual item's group, even if this
// ingress must forward. An index or an old location can sort first.
func (d *DynamoDBServer) prepareItemAttempt(ctx context.Context, req *kv.OperationGroup[kv.OP], observed uint64) (bool, error) {
	if len(req.Elems) == 0 || req.Elems[0] == nil || len(req.Elems[0].Key) == 0 {
		return false, errors.New("missing DynamoDB item mutation")
	}
	key := req.Elems[0].Key
	legacy, err := d.itemWriteLegacyAttempt(ctx, req)
	if err != nil {
		return false, err
	}
	legacy, err = d.chooseNewItemReceipt(ctx, req, key, legacy)
	if err != nil {
		return false, err
	}
	if err := d.bindItemAttempt(req, observed, legacy); err != nil {
		return false, err
	}
	if !d.canStampItemAttempt(key) {
		// Keep the identity and namespace. Only the owner stamps this write.
		return legacy, nil
	}
	// Allocate through the coordinator so TSO-enabled deployments use the
	// same timestamp source as Dispatch.
	req.CommitTS, err = kv.NextTimestampAfterThrough(ctx, d.coordinator, req.StartTS, "dynamodb item-write first attempt: allocate commitTS")
	if err != nil {
		return false, errors.WithStack(err)
	}
	return legacy, nil
}

func (d *DynamoDBServer) canStampItemAttempt(key []byte) bool {
	return d.coordinator.IsLeader() && d.coordinator.IsLeaderForKey(key)
}

func (d *DynamoDBServer) chooseNewItemReceipt(ctx context.Context, req *kv.OperationGroup[kv.OP], key []byte, legacy bool) (bool, error) {
	gate, ok := d.store.(interface {
		CanForwardDynamoItemReceipt(context.Context, []byte) (bool, error)
	})
	if ok && legacy && !d.canStampItemAttempt(key) {
		forward, err := gate.CanForwardDynamoItemReceipt(ctx, key)
		if err != nil {
			return false, errors.WithStack(err)
		}
		if forward {
			req.DynamoItemReceipt = true
			req.PrimaryKey = bytes.Clone(key)
			return false, nil
		}
	}
	if legacy && !d.canStampItemAttempt(key) {
		if gate, ok := d.store.(interface {
			CanForwardDynamoTableReceipt(context.Context, []byte) (bool, error)
		}); ok {
			forward, err := gate.CanForwardDynamoTableReceipt(ctx, key)
			if err != nil {
				return false, errors.WithStack(err)
			}
			legacy = !forward
		}
	}
	return legacy, d.selectItemReceipt(ctx, req, key, legacy)
}

func (d *DynamoDBServer) selectItemReceipt(ctx context.Context, req *kv.OperationGroup[kv.OP], key []byte, legacy bool) error {
	gate, ok := d.store.(interface {
		DynamoItemReceiptsActive(context.Context, []byte) (bool, error)
	})
	if !ok {
		return nil
	}
	active, err := gate.DynamoItemReceiptsActive(ctx, key)
	if err != nil {
		return errors.WithStack(err)
	}
	if active && legacy {
		return kv.ErrDynamoReceiptInactive
	}
	if active {
		req.DynamoItemReceipt = true
		req.PrimaryKey = bytes.Clone(key)
	}
	return nil
}

func itemWriteDispatchFailure(plan *itemWritePlan, readTimestamp kv.ReadTimestamp, commitTS uint64, legacy bool, dispErr error) (*itemWritePlan, *reusableItemWrite, error) {
	// dispErr is already wrapped by commitItemWrite.
	if !shouldPreserveTransactWriteAttempt(dispErr) {
		return nil, nil, dispErr
	}
	if legacy {
		return nil, nil, errors.WithStack(errors.Join(kv.ErrTransactionOutcomeUnknown, dispErr))
	}
	return nil, &reusableItemWrite{
		plan: plan, readTimestamp: readTimestamp, commitTS: commitTS,
		candidates: []uint64{commitTS},
	}, dispErr
}

func (d *DynamoDBServer) itemAttemptRoute() uint64 {
	if routes, ok := d.store.(interface{ ReadFenceRouteVersion() uint64 }); ok {
		version := routes.ReadFenceRouteVersion()
		if version == 0 {
			return kv.ObservedRouteVersionZero
		}
		return kv.EncodeObservedRouteVersion(version)
	}
	return 0
}

func (d *DynamoDBServer) itemWriteLegacyAttempt(ctx context.Context, req *kv.OperationGroup[kv.OP]) (bool, error) {
	if d.txnAttemptCapabilityGate == nil {
		return false, nil
	}
	err := d.txnAttemptCapabilityGate(ctx, kv.PrimaryKeyForElems(req.Elems))
	if errors.Is(err, kv.ErrTxnAttemptInactive) {
		return true, nil
	}
	if err != nil {
		return false, errors.WithStack(errors.Join(kv.ErrTransactionOutcomeUnknown, err))
	}
	return false, nil
}

func (d *DynamoDBServer) bindItemAttempt(req *kv.OperationGroup[kv.OP], observed uint64, legacy bool) error {
	if legacy {
		return nil
	}
	if observed != d.itemAttemptRoute() {
		return kv.ErrRouteWriteFenced
	}
	req.ObservedRouteVersion = observed
	id, err := newTxnAttemptID()
	if err != nil {
		return errors.WithStack(err)
	}
	req.TxnAttemptID = id
	return nil
}

// itemWriteReuseAttempt runs one reuse iteration: re-dispatch the captured write
// set under a fresh commit_ts carrying pending.commitTS as PrevCommitTS, so the
// FSM probes whether the prior attempt landed.
func (d *DynamoDBServer) itemWriteReuseAttempt(
	ctx context.Context,
	tableName string,
	pending *reusableItemWrite,
) (*itemWritePlan, *reusableItemWrite, error) {
	if pending.plan.req.ObservedRouteVersion != d.itemAttemptRoute() {
		return nil, pending, kv.ErrTransactionOutcomeUnknown
	}
	if !d.canStampItemAttempt(pending.plan.req.Elems[0].Key) {
		return d.resolveReuseWriteConflict(ctx, tableName, pending, 0, kv.ErrTransactionOutcomeUnknown)
	}
	commitTS, err := kv.NextTimestampAfterThrough(ctx, d.coordinator, pending.plan.req.StartTS, "dynamodb item-write reuse: allocate commitTS")
	if err != nil {
		return nil, pending, errors.WithStack(err)
	}
	pending.plan.req.CommitTS = commitTS
	pending.plan.req.PrevCommitTS = pending.commitTS
	dispErr := d.commitItemWrite(ctx, pending.readTimestamp, pending.plan.req)
	if dispErr == nil {
		return d.finishItemWriteAttempt(ctx, tableName, pending.plan)
	}
	if errors.Is(dispErr, kv.ErrTransactionOutcomeUnknown) || errors.Is(dispErr, store.ErrWriteConflict) || errors.Is(dispErr, kv.ErrDynamoReceiptInactive) {
		return d.resolveReuseWriteConflict(ctx, tableName, pending, commitTS, dispErr)
	}
	if isRetryableTransactWriteError(dispErr) {
		// Still ambiguous (e.g. TxnLocked): this reuse may itself have
		// landed, so the next retry must probe THIS commit_ts. Route-fence
		// rejections are retryable but happen before this write set can apply,
		// so keep the older witness.
		if shouldPreserveTransactWriteAttempt(dispErr) {
			pending.candidates = append(pending.candidates, commitTS)
			pending.commitTS = commitTS
		}
		return nil, pending, dispErr
	}
	return nil, nil, dispErr
}

// A successful no-op may itself lose its reply. Only the receipt for the
// immutable attempt can authorize returning its cached result.
func (d *DynamoDBServer) resolveReuseWriteConflict(
	ctx context.Context, tableName string, pending *reusableItemWrite, commitTS uint64, dispErr error,
) (*itemWritePlan, *reusableItemWrite, error) {
	if commitTS != 0 {
		pending.candidates = append(pending.candidates, commitTS)
	}
	req := pending.plan.req
	landed, err := kv.ResolveDynamoAttempt(ctx, d.store, req, pending.candidates)
	if err != nil || d.itemAttemptRoute() != req.ObservedRouteVersion {
		return nil, pending, errors.Join(kv.ErrTransactionOutcomeUnknown, err)
	}
	if landed {
		return d.finishItemWriteAttempt(ctx, tableName, pending.plan)
	}
	return nil, nil, dispErr
}

// finishItemWriteAttempt runs the table-generation fence after a successful
// commit. Returns (plan, nil, nil) when the write is durable; (nil, nil, nil)
// when the generation changed and the caller must recompute from a fresh read;
// (nil, nil, err) on a fence error.
func (d *DynamoDBServer) finishItemWriteAttempt(
	ctx context.Context,
	tableName string,
	plan *itemWritePlan,
) (*itemWritePlan, *reusableItemWrite, error) {
	retry, verifyErr := d.handleGenerationFenceResult(
		ctx,
		d.verifyTableGeneration(ctx, tableName, plan.generation),
		plan.cleanup,
	)
	if verifyErr != nil {
		return nil, nil, verifyErr
	}
	if retry {
		return nil, nil, nil
	}
	return plan, nil, nil
}

func (d *DynamoDBServer) preparePutItemWrite(ctx context.Context, in putItemInput, readTS uint64) (*itemWritePlan, error) {
	schema, exists, err := d.loadTableSchemaAt(ctx, in.TableName, readTS)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	if !exists {
		return nil, newDynamoAPIError(http.StatusBadRequest, dynamoErrResourceNotFound, "table not found")
	}
	if err := validatePutItemAdminPathKey(in, schema); err != nil {
		return nil, err
	}
	itemKey, err := schema.itemKeyFromAttributes(in.Item)
	if err != nil {
		return nil, newDynamoAPIError(http.StatusBadRequest, dynamoErrValidation, err.Error())
	}
	keyAttrs, err := primaryKeyAttributes(schema.PrimaryKey, in.Item)
	if err != nil {
		return nil, err
	}
	currentLocation, found, err := d.readLogicalItemAt(ctx, schema, keyAttrs, readTS)
	if err != nil {
		return nil, err
	}
	var current map[string]attributeValue
	if found {
		current = currentLocation.item
	}
	if err := validateConditionOnItem(
		in.ConditionExpression,
		in.ExpressionAttributeNames,
		in.ExpressionAttributeValues,
		valueOrEmptyMap(current, found),
	); err != nil {
		return nil, newDynamoAPIError(http.StatusBadRequest, dynamoErrConditionalFailed, err.Error())
	}
	req, cleanup, err := buildItemWriteRequestWithSource(schema, itemKey, in.Item, currentLocation)
	if err != nil {
		return nil, err
	}
	return &itemWritePlan{
		req:        req,
		generation: schema.Generation,
		cleanup:    cleanup,
		current:    cloneAttributeValueMap(current),
		next:       cloneAttributeValueMap(in.Item),
	}, nil
}

func validatePutItemAdminPathKey(in putItemInput, schema *dynamoTableSchema) error {
	if !in.checkAdminPathKey {
		return nil
	}
	return validateAdminPathKeyCoversPrimaryKey(schema, in.adminPathKey, in.Item)
}

func (d *DynamoDBServer) commitItemWrite(ctx context.Context, readTimestamp kv.ReadTimestamp, req *kv.OperationGroup[kv.OP]) error {
	dispatchCtx := readTimestamp.WithDispatchVoucher(ctx)
	if req.CommitTS == 0 {
		_, err := kv.DispatchWithLeaderIssuedCommitTS(dispatchCtx, d.coordinator, req)
		return normalizeDynamoWriteDispatchError(err)
	}
	_, err := d.dispatchWriteWithReadTimestamp(dispatchCtx, req)
	if err != nil {
		return errors.WithStack(err)
	}
	return nil
}

func (d *DynamoDBServer) deleteItem(w http.ResponseWriter, r *http.Request) {
	in, shouldReturnOld, err := decodeDeleteItemInput(maxDynamoBodyReader(w, r))
	if err != nil {
		writeDynamoErrorFromErr(w, err)
		return
	}
	if err := d.ensureLegacyTableMigration(r.Context(), in.TableName); err != nil {
		writeDynamoErrorFromErr(w, err)
		return
	}
	unlock, err := d.lockItemForWrite(r.Context(), in.TableName, in.Key)
	if err != nil {
		writeDynamoErrorFromErr(w, err)
		return
	}
	defer unlock()
	plan, err := d.deleteItemWithRetry(r.Context(), in)
	if err != nil {
		writeDynamoErrorFromErr(w, err)
		return
	}
	if len(plan.current) > 0 {
		d.observeWrittenItems(r.Context(), in.TableName, 1)
	}
	resp := map[string]any{}
	if shouldReturnOld && len(plan.current) > 0 {
		resp["Attributes"] = plan.current
	}
	writeDynamoJSON(w, resp)
}

func decodeDeleteItemInput(bodyReader io.Reader) (deleteItemInput, bool, error) {
	body, err := io.ReadAll(bodyReader)
	if err != nil {
		return deleteItemInput{}, false, newDynamoAPIError(http.StatusBadRequest, dynamoErrValidation, err.Error())
	}
	var in deleteItemInput
	if err := json.Unmarshal(body, &in); err != nil {
		return deleteItemInput{}, false, newDynamoAPIError(http.StatusBadRequest, dynamoErrValidation, err.Error())
	}
	if strings.TrimSpace(in.TableName) == "" {
		return deleteItemInput{}, false, newDynamoAPIError(http.StatusBadRequest, dynamoErrValidation, "missing table name")
	}
	shouldReturnOld, err := parseDeleteItemReturnValues(in.ReturnValues)
	if err != nil {
		return deleteItemInput{}, false, err
	}
	return in, shouldReturnOld, nil
}

func parseDeleteItemReturnValues(returnValues string) (bool, error) {
	switch strings.TrimSpace(returnValues) {
	case "", dynamoReturnValueNone:
		return false, nil
	case dynamoReturnValueAllOld:
		return true, nil
	default:
		return false, newDynamoAPIError(http.StatusBadRequest, dynamoErrValidation, "unsupported ReturnValues")
	}
}

type deleteItemPlan struct {
	req        *kv.OperationGroup[kv.OP]
	generation uint64
	current    map[string]attributeValue
}

func (d *DynamoDBServer) deleteItemWithRetry(ctx context.Context, in deleteItemInput) (*deleteItemPlan, error) {
	var deletePlan *deleteItemPlan
	_, err := d.retryItemWriteWithGeneration(
		ctx,
		in.TableName,
		in.Key,
		"delete retry attempts exhausted",
		func(readTS uint64) (*itemWritePlan, error) {
			var err error
			deletePlan, err = d.prepareDeleteItemWrite(ctx, in, readTS)
			if err != nil {
				return nil, err
			}
			return &itemWritePlan{
				req:        deletePlan.req,
				generation: deletePlan.generation,
			}, nil
		},
	)
	if err != nil {
		return nil, err
	}
	return deletePlan, nil
}

func (d *DynamoDBServer) prepareDeleteItemWrite(ctx context.Context, in deleteItemInput, readTS uint64) (*deleteItemPlan, error) {
	schema, exists, err := d.loadTableSchemaAt(ctx, in.TableName, readTS)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	if !exists {
		return nil, newDynamoAPIError(http.StatusBadRequest, dynamoErrResourceNotFound, "table not found")
	}
	itemKey, err := schema.itemKeyFromAttributes(in.Key)
	if err != nil {
		return nil, newDynamoAPIError(http.StatusBadRequest, dynamoErrValidation, err.Error())
	}
	currentLocation, found, err := d.readLogicalItemAt(ctx, schema, in.Key, readTS)
	if err != nil {
		return nil, err
	}
	current := map[string]attributeValue(nil)
	if found {
		current = currentLocation.item
	}
	if err := validateConditionOnItem(
		in.ConditionExpression,
		in.ExpressionAttributeNames,
		in.ExpressionAttributeValues,
		valueOrEmptyMap(current, found),
	); err != nil {
		return nil, newDynamoAPIError(http.StatusBadRequest, dynamoErrConditionalFailed, err.Error())
	}
	if !found {
		return &deleteItemPlan{current: nil}, nil
	}
	req, err := buildItemDeleteRequestWithSource(currentLocation)
	if err != nil {
		return nil, err
	}
	req.ReadKeys = append(req.ReadKeys, dynamoItemSnapshotSealKey(in.TableName, schema.Generation, itemKey))
	return &deleteItemPlan{
		req:        req,
		generation: schema.Generation,
		current:    cloneAttributeValueMap(current),
	}, nil
}

func (d *DynamoDBServer) updateItem(w http.ResponseWriter, r *http.Request) {
	in, err := decodeUpdateItemInput(maxDynamoBodyReader(w, r))
	if err != nil {
		writeDynamoErrorFromErr(w, err)
		return
	}
	if err := d.ensureLegacyTableMigration(r.Context(), in.TableName); err != nil {
		writeDynamoErrorFromErr(w, err)
		return
	}
	unlock, err := d.lockItemForWrite(r.Context(), in.TableName, in.Key)
	if err != nil {
		writeDynamoErrorFromErr(w, err)
		return
	}
	defer unlock()
	plan, err := d.updateItemWithRetry(r.Context(), in)
	if err != nil {
		writeDynamoErrorFromErr(w, err)
		return
	}
	d.observeWrittenItems(r.Context(), in.TableName, 1)
	resp := map[string]any{}
	if attrs := updateItemReturnAttributes(in.ReturnValues, plan.current, plan.next); len(attrs) > 0 {
		resp["Attributes"] = attrs
	}
	writeDynamoJSON(w, resp)
}

func decodeUpdateItemInput(bodyReader io.Reader) (updateItemInput, error) {
	body, err := io.ReadAll(bodyReader)
	if err != nil {
		return updateItemInput{}, newDynamoAPIError(http.StatusBadRequest, dynamoErrValidation, err.Error())
	}
	var in updateItemInput
	if err := json.Unmarshal(body, &in); err != nil {
		return updateItemInput{}, newDynamoAPIError(http.StatusBadRequest, dynamoErrValidation, err.Error())
	}
	if strings.TrimSpace(in.TableName) == "" {
		return updateItemInput{}, newDynamoAPIError(http.StatusBadRequest, dynamoErrValidation, "missing table name")
	}
	if err := validateUpdateItemReturnValues(in.ReturnValues); err != nil {
		return updateItemInput{}, err
	}
	return in, nil
}

func validateUpdateItemReturnValues(returnValues string) error {
	switch strings.TrimSpace(returnValues) {
	case "",
		dynamoReturnValueNone,
		dynamoReturnValueAllOld,
		dynamoReturnValueUpdatedOld,
		dynamoReturnValueAllNew,
		dynamoReturnValueUpdatedNew:
		return nil
	default:
		return newDynamoAPIError(http.StatusBadRequest, dynamoErrValidation, "unsupported ReturnValues")
	}
}

func (d *DynamoDBServer) updateItemWithRetry(ctx context.Context, in updateItemInput) (*itemWritePlan, error) {
	return d.retryItemWriteWithGeneration(
		ctx,
		in.TableName,
		in.Key,
		"update retry attempts exhausted",
		func(readTS uint64) (*itemWritePlan, error) {
			return d.prepareUpdateItemWrite(ctx, in, readTS)
		},
	)
}

func (d *DynamoDBServer) prepareUpdateItemWrite(ctx context.Context, in updateItemInput, readTS uint64) (*itemWritePlan, error) {
	schema, exists, err := d.loadTableSchemaAt(ctx, in.TableName, readTS)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	if !exists {
		return nil, newDynamoAPIError(http.StatusBadRequest, dynamoErrResourceNotFound, "table not found")
	}
	itemKey, err := schema.itemKeyFromAttributes(in.Key)
	if err != nil {
		return nil, newDynamoAPIError(http.StatusBadRequest, dynamoErrValidation, err.Error())
	}
	currentLocation, found, err := d.readLogicalItemAt(ctx, schema, in.Key, readTS)
	if err != nil {
		return nil, err
	}
	var current map[string]attributeValue
	if !found {
		current = map[string]attributeValue{}
	} else {
		current = currentLocation.item
	}
	nextItem, err := buildUpdatedItem(schema, in, current)
	if err != nil {
		return nil, err
	}
	req, cleanup, err := buildItemWriteRequestWithSource(schema, itemKey, nextItem, currentLocation)
	if err != nil {
		return nil, err
	}
	return &itemWritePlan{
		req:        req,
		generation: schema.Generation,
		cleanup:    cleanup,
		current:    cloneAttributeValueMap(current),
		next:       cloneAttributeValueMap(nextItem),
	}, nil
}

func buildUpdatedItem(schema *dynamoTableSchema, in updateItemInput, current map[string]attributeValue) (map[string]attributeValue, error) {
	if err := validateConditionOnItem(in.ConditionExpression, in.ExpressionAttributeNames, in.ExpressionAttributeValues, current); err != nil {
		return nil, newDynamoAPIError(http.StatusBadRequest, dynamoErrConditionalFailed, err.Error())
	}
	nextItem := cloneAttributeValueMap(current)
	maps.Copy(nextItem, in.Key)
	if err := applyUpdateExpression(in.UpdateExpression, in.ExpressionAttributeNames, in.ExpressionAttributeValues, nextItem); err != nil {
		return nil, newDynamoAPIError(http.StatusBadRequest, dynamoErrValidation, err.Error())
	}
	if err := ensurePrimaryKeyUnchanged(schema.PrimaryKey, in.Key, nextItem); err != nil {
		return nil, newDynamoAPIError(http.StatusBadRequest, dynamoErrValidation, err.Error())
	}
	return nextItem, nil
}

func ensurePrimaryKeyUnchanged(keySchema dynamoKeySchema, originalKey map[string]attributeValue, nextItem map[string]attributeValue) error {
	if err := ensureSinglePrimaryKeyUnchanged(keySchema.HashKey, originalKey, nextItem); err != nil {
		return err
	}
	if keySchema.RangeKey != "" {
		if err := ensureSinglePrimaryKeyUnchanged(keySchema.RangeKey, originalKey, nextItem); err != nil {
			return err
		}
	}
	return nil
}

func ensureSinglePrimaryKeyUnchanged(attrName string, originalKey map[string]attributeValue, nextItem map[string]attributeValue) error {
	keyVal, ok := originalKey[attrName]
	if !ok {
		return errors.New("missing key attribute")
	}
	nextVal, ok := nextItem[attrName]
	if !ok {
		return errors.New("cannot remove key attribute")
	}
	if !attributeValueEqual(keyVal, nextVal) {
		return errors.New("cannot update primary key attribute")
	}
	return nil
}

type dynamoItemLocation struct {
	schema *dynamoTableSchema
	key    []byte
	item   map[string]attributeValue
}

func buildItemWriteRequestWithSource(
	targetSchema *dynamoTableSchema,
	targetKey []byte,
	nextItem map[string]attributeValue,
	current *dynamoItemLocation,
) (*kv.OperationGroup[kv.OP], [][]byte, error) {
	payload, err := encodeStoredDynamoItem(nextItem)
	if err != nil {
		return nil, nil, errors.WithStack(err)
	}
	elems := []*kv.Elem[kv.OP]{{Op: kv.Put, Key: targetKey, Value: payload}}
	cleanup := [][]byte{targetKey}
	delKeys, putKeys, err := itemStorageDelta(targetSchema, targetKey, nextItem, current)
	if err != nil {
		return nil, nil, newDynamoAPIError(http.StatusBadRequest, dynamoErrValidation, err.Error())
	}
	for _, key := range delKeys {
		elems = append(elems, &kv.Elem[kv.OP]{Op: kv.Del, Key: key})
	}
	for _, key := range putKeys {
		elems = append(elems, &kv.Elem[kv.OP]{Op: kv.Put, Key: key, Value: targetKey})
		cleanup = append(cleanup, key)
	}
	return &kv.OperationGroup[kv.OP]{
		IsTxn:    true,
		StartTS:  0,
		Elems:    elems,
		ReadKeys: [][]byte{dynamoItemSnapshotSealKey(targetSchema.TableName, targetSchema.Generation, targetKey)},
	}, cleanup, nil
}

func itemStorageDelta(
	targetSchema *dynamoTableSchema,
	targetKey []byte,
	nextItem map[string]attributeValue,
	current *dynamoItemLocation,
) ([][]byte, [][]byte, error) {
	if current != nil && !bytes.Equal(current.key, targetKey) {
		if err := validateItemMigrationLocations(targetSchema, targetKey, nextItem, current); err != nil {
			return nil, nil, err
		}
	}
	oldKeys, err := itemStorageKeys(current)
	if err != nil {
		return nil, nil, err
	}
	newKeys, err := targetSchema.gsiEntryKeysForItem(nextItem)
	if err != nil {
		return nil, nil, err
	}
	newSet := bytesToSet(newKeys)
	oldSet := bytesToSet(oldKeys)
	delete(oldSet, string(targetKey))
	delKeys := make([][]byte, 0, len(oldKeys))
	for key, raw := range oldSet {
		if _, ok := newSet[key]; ok {
			continue
		}
		delKeys = append(delKeys, raw)
	}
	putKeys := make([][]byte, 0, len(newKeys))
	for key, raw := range newSet {
		if _, ok := oldSet[key]; ok {
			continue
		}
		putKeys = append(putKeys, raw)
	}
	return delKeys, putKeys, nil
}

// The legacy and ordered codecs use different physical keys for the same
// item. Verify the location pair while the producer has both schemas.
func validateItemMigrationLocations(
	target *dynamoTableSchema, targetKey []byte, item map[string]attributeValue, source *dynamoItemLocation,
) error {
	canonicalTarget, err := target.itemKeyFromAttributes(item)
	if err != nil {
		return err
	}
	canonicalSource, err := source.schema.itemKeyFromAttributes(item)
	if err != nil {
		return err
	}
	sourceMatches := bytes.Equal(canonicalSource, source.key)
	if !sourceMatches && !source.schema.usesOrderedKeyEncoding() {
		sourceMatches = matchesLegacyMigrationKey(source.schema, source.key, item)
	}
	if !bytes.Equal(canonicalTarget, targetKey) || !sourceMatches {
		return errors.New("DynamoDB migration locations must refer to the same item")
	}
	return nil
}

// Legacy keys preserve numeric spelling even when the item payload is
// updated with an equivalent number. Check both typed key components.
func matchesLegacyMigrationKey(schema *dynamoTableSchema, key []byte, item map[string]attributeValue) bool {
	prefix := dynamoItemPrefixForTable(schema.TableName, schema.Generation)
	suffix, ok := bytes.CutPrefix(key, prefix)
	if !ok {
		return false
	}
	hash, sortKey, ok := strings.Cut(string(suffix), "|")
	if !ok || !matchesLegacyMigrationSegment(hash, item[schema.PrimaryKey.HashKey]) {
		return false
	}
	if schema.PrimaryKey.RangeKey == "" {
		return sortKey == ""
	}
	return matchesLegacyMigrationSegment(sortKey, item[schema.PrimaryKey.RangeKey])
}

func matchesLegacyMigrationSegment(segment string, expected attributeValue) bool {
	raw, err := decodeDynamoSegment(segment)
	if err != nil || encodeDynamoSegment(raw) != segment {
		return false
	}
	if expected.N == nil {
		text, err := attributeValueAsKey(expected)
		return err == nil && raw == text
	}
	got, err := encodeNumericKeyBytes(raw)
	if err != nil {
		return false
	}
	want, err := encodeNumericKeyBytes(expected.numberValue())
	return err == nil && bytes.Equal(got, want)
}

func itemStorageKeys(current *dynamoItemLocation) ([][]byte, error) {
	if current == nil || len(current.item) == 0 {
		return nil, nil
	}
	gsiKeys, err := current.schema.gsiEntryKeysForItem(current.item)
	if err != nil {
		return nil, err
	}
	out := make([][]byte, 0, len(gsiKeys)+1)
	out = append(out, bytes.Clone(current.key))
	out = append(out, gsiKeys...)
	return out, nil
}

func bytesToSet(keys [][]byte) map[string][]byte {
	out := make(map[string][]byte, len(keys))
	for _, key := range keys {
		out[string(key)] = key
	}
	return out
}

func putItemReturnAttributes(returnValues string, current map[string]attributeValue) map[string]attributeValue {
	if !strings.EqualFold(strings.TrimSpace(returnValues), dynamoReturnValueAllOld) || len(current) == 0 {
		return nil
	}
	return cloneAttributeValueMap(current)
}

func updateItemReturnAttributes(returnValues string, current map[string]attributeValue, next map[string]attributeValue) map[string]attributeValue {
	switch strings.TrimSpace(returnValues) {
	case "", dynamoReturnValueNone:
		return nil
	case dynamoReturnValueAllOld:
		if len(current) == 0 {
			return nil
		}
		return cloneAttributeValueMap(current)
	case dynamoReturnValueAllNew:
		return cloneAttributeValueMap(next)
	case dynamoReturnValueUpdatedOld:
		return selectUpdatedAttributes(current, next, true)
	case dynamoReturnValueUpdatedNew:
		return selectUpdatedAttributes(current, next, false)
	default:
		return nil
	}
}

func selectUpdatedAttributes(current map[string]attributeValue, next map[string]attributeValue, oldValues bool) map[string]attributeValue {
	keys := updatedAttributeNames(current, next)
	if len(keys) == 0 {
		return nil
	}
	out := make(map[string]attributeValue, len(keys))
	for _, key := range keys {
		if oldValues {
			if value, ok := current[key]; ok {
				out[key] = value
			}
			continue
		}
		if value, ok := next[key]; ok {
			out[key] = value
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func updatedAttributeNames(current map[string]attributeValue, next map[string]attributeValue) []string {
	seen := make(map[string]struct{}, len(current)+len(next))
	for name := range current {
		seen[name] = struct{}{}
	}
	for name := range next {
		seen[name] = struct{}{}
	}
	names := make([]string, 0, len(seen))
	for name := range seen {
		names = append(names, name)
	}
	sort.Strings(names)
	out := make([]string, 0, len(names))
	for _, name := range names {
		oldVal, oldOK := current[name]
		newVal, newOK := next[name]
		if !oldOK && !newOK {
			continue
		}
		if oldOK && newOK && attributeValueEqual(oldVal, newVal) {
			continue
		}
		out = append(out, name)
	}
	return out
}

func buildItemDeleteRequestWithSource(current *dynamoItemLocation) (*kv.OperationGroup[kv.OP], error) {
	if current == nil {
		return &kv.OperationGroup[kv.OP]{
			IsTxn:   true,
			StartTS: 0,
			Elems:   nil,
		}, nil
	}
	elems := []*kv.Elem[kv.OP]{{Op: kv.Del, Key: current.key}}
	delKeys, err := itemStorageKeys(current)
	if err != nil {
		return nil, newDynamoAPIError(http.StatusBadRequest, dynamoErrValidation, err.Error())
	}
	for _, key := range delKeys {
		if bytes.Equal(key, current.key) {
			continue
		}
		elems = append(elems, &kv.Elem[kv.OP]{Op: kv.Del, Key: key})
	}
	return &kv.OperationGroup[kv.OP]{
		IsTxn:   true,
		StartTS: 0,
		Elems:   elems,
	}, nil
}
