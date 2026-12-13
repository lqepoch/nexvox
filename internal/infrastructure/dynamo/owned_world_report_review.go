package dynamo

import (
	"context"
	"crypto/rand"
	"errors"
	"strconv"
	"time"
	"unicode/utf8"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/lqepoch/nexvox/internal/app/identity"
	"github.com/lqepoch/nexvox/internal/domain/message"
	"github.com/lqepoch/nexvox/internal/service/report"
)

const worldReportDecisionReceipt = "nexvox-world-report-decision-receipt-v1"

type reportReviewSnapshot struct {
	reviewer ownedReportReviewer
	record   ownedWorldReportCase
	row      map[string]types.AttributeValue
	receipt  map[string]types.AttributeValue
}

func (o *OwnedWorldReports) reviewContext(ctx context.Context, actor identity.Authenticated) (context.Context, context.CancelFunc, error) {
	if o == nil || ctx == nil || ctx.Err() != nil || actor.Tenant != o.route.Tenant() || actor.User.String() == "" {
		return nil, nil, report.ErrNotFound
	}
	now := time.Now()
	deadline := now.Add(2 * time.Second)
	if actor.ExpiresAt.Before(deadline) {
		deadline = actor.ExpiresAt
	}
	if !now.Before(deadline) {
		return nil, nil, report.ErrNotFound
	}
	bounded, stop := context.WithDeadline(ctx, deadline)
	return bounded, stop, nil
}

func (o *OwnedWorldReports) reviewSnapshot(ctx context.Context, actor identity.Authenticated, action reportReviewerAction,
	id message.ID, receiptKey map[string]types.AttributeValue,
) (reportReviewSnapshot, error) {
	var empty reportReviewSnapshot
	get := func(table string, key map[string]types.AttributeValue) types.TransactGetItem {
		return types.TransactGetItem{Get: &types.Get{TableName: &table, Key: key}}
	}
	items := []types.TransactGetItem{get(o.authority, reportReviewerKey(o.route, actor.User)), get(o.cases, reportCaseKey(o.route, id))}
	if receiptKey != nil {
		items = append(items, get(o.cases, receiptKey))
	}
	out, err := o.client.TransactGetItems(ctx, &dynamodb.TransactGetItemsInput{TransactItems: items}, singleAttempt)
	now := time.Now()
	deadline, _ := ctx.Deadline()
	if err != nil || out == nil || len(out.Responses) != len(items) || ctx.Err() != nil || !now.Before(deadline) {
		return empty, report.ErrUnavailable
	}
	reviewer, authorized := o.readReviewer(out.Responses[0].Item, actor, action, now, deadline)
	row := out.Responses[1].Item
	record, exists := o.readCase(row, id, now)
	if !authorized || !exists {
		return empty, report.ErrNotFound
	}
	snapshot := reportReviewSnapshot{reviewer: reviewer, record: record, row: row}
	if receiptKey != nil {
		snapshot.receipt = out.Responses[2].Item
	}
	return snapshot, nil
}

func (o *OwnedWorldReports) exactCase(prior ownedWorldReportCase) *types.ConditionCheck {
	state := prior.state
	return &types.ConditionCheck{
		TableName: &o.cases, Key: reportCaseKey(o.route, state.ID),
		ConditionExpression: aws.String("#s = :s AND #t = :t AND #w = :w AND #c = :c AND #id = :id AND #r = :r AND #e = :e AND #a = :a AND #at = :at AND #target = :target AND #proof = :proof"),
		ExpressionAttributeNames: map[string]string{
			"#s": "schema", "#t": "tenant", "#w": "world", "#c": "channel", "#id": "case_id", "#r": "revision", "#e": "expires_at",
			"#a": "evidence_audience", "#at": "evidence_at", "#target": "target", "#proof": "evidence_digest",
		},
		ExpressionAttributeValues: map[string]types.AttributeValue{
			":s": str(worldReportCaseSchema), ":t": str(o.route.Tenant().String()), ":w": str(o.route.World().String()),
			":c": str(o.route.Channel().String()), ":id": str(state.ID.String()), ":r": protectedUint(state.Revision),
			":e": str(state.ExpiresAt.UTC().Format(time.RFC3339Nano)), ":a": protectedUint(prior.audience),
			":at": str(prior.stamp), ":target": str(prior.target.String()), ":proof": str(prior.digest),
		},
	}
}

func (o *OwnedWorldReports) auditCase(kind, operation string, who identity.UserID, c report.Case, now time.Time) map[string]types.AttributeValue {
	row := o.scopeRow(reportAuditKey(o.route, c.ID, kind, operation), worldReportAuditSchema)
	row["case_id"], row["actor"], row["action"] = str(c.ID.String()), str(who.String()), str(kind)
	row["revision"], row["observed_at"], row["ttl"] = protectedUint(c.Revision), str(now.UTC().Format(time.RFC3339Nano)), protectedUint(protectedCleanupSecond(c.ExpiresAt))
	return row
}

func (o *OwnedWorldReports) readCaseEvidence(ctx context.Context, c ownedWorldReportCase) (message.Envelope, *types.ConditionCheck, error) {
	var empty message.Envelope
	item := protectedWorldEvidenceGet(o.chat, o.route, c.target).Get
	item.ExpressionAttributeNames["#body"] = "body"
	item.ProjectionExpression = aws.String(aws.ToString(item.ProjectionExpression) + ",#body")
	out, err := o.client.GetItem(ctx, &dynamodb.GetItemInput{TableName: item.TableName, Key: item.Key, ConsistentRead: aws.Bool(true),
		ProjectionExpression: item.ProjectionExpression, ExpressionAttributeNames: item.ExpressionAttributeNames}, singleAttempt)
	if err != nil || out == nil || ctx.Err() != nil {
		return empty, nil, report.ErrUnavailable
	}
	row := out.Item
	body, ok := row["body"].(*types.AttributeValueMemberS)
	stamp, err := readReportTime(row, "accepted_at")
	if err != nil || !ok || body == nil || !utf8.ValidString(body.Value) || len(body.Value) > maxBodyBytes ||
		!protectedWorldEvidenceMatches(row, o.route, c.target) || getString(row, "accepted_at") != c.stamp ||
		protectedReadUint(row["audience_revision"]) != c.audience || hash(body.Value) != c.digest {
		return empty, nil, report.ErrNotFound
	}
	value, err := message.NewEnvelope(c.target, body.Value, stamp)
	if err != nil {
		return empty, nil, report.ErrUnavailable
	}
	fence := protectedWorldEvidenceFence{audience: protectedWorldAudienceFence{route: o.route, revision: c.audience},
		original: c.target, accepted: c.stamp}
	check := fence.conditions(o.authority, o.chat)[1].ConditionCheck
	check.ConditionExpression = aws.String(aws.ToString(check.ConditionExpression) + " AND #body = :body")
	check.ExpressionAttributeNames["#body"], check.ExpressionAttributeValues[":body"] = "body", str(body.Value)
	return value, check, nil
}

// ViewEvidence releases one exact immutable source only after the currently authorized access audit commits.
// ViewEvidence 仅在当前获准的访问审计提交后才释放一条确切不可变来源。
func (o *OwnedWorldReports) ViewEvidence(ctx context.Context, actor identity.Authenticated, id message.ID) (message.Envelope, error) {
	var empty message.Envelope
	if id == (message.ID{}) {
		return empty, report.ErrInvalid
	}
	ctx, stop, err := o.reviewContext(ctx, actor)
	if err != nil {
		return empty, err
	}
	defer stop()
	view, err := o.reviewSnapshot(ctx, actor, reportReviewInspect, id, nil)
	if err != nil {
		return empty, err
	}
	ctx, stop = context.WithDeadline(ctx, view.record.state.ExpiresAt)
	defer stop()
	deadline, _ := ctx.Deadline()
	view.reviewer.until = deadline
	evidence, check, err := o.readCaseEvidence(ctx, view.record)
	if err != nil {
		return empty, err
	}
	now := time.Now()
	if ctx.Err() != nil || !now.Before(deadline) || !view.record.state.Current(now) {
		return empty, report.ErrUnavailable
	}
	audit := o.auditCase("evidence_viewed", rand.Text(), view.reviewer.user, view.record.state, now)
	tx := []types.TransactWriteItem{o.reviewerCondition(view.reviewer), {ConditionCheck: o.exactCase(view.record)}, {ConditionCheck: check}, reportPut(o.cases, audit)}
	written, err := o.client.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{TransactItems: tx}, singleAttempt)
	if ctx.Err() != nil || !time.Now().Before(deadline) {
		return empty, report.ErrUnavailable
	}
	if reportConditional(err, 0, 3) {
		return empty, report.ErrNotFound
	}
	if err != nil || written == nil {
		return empty, report.ErrUnavailable
	}
	return evidence, nil
}

// ResolveCase records disposition only, without modifying moderation or live connections.
// ResolveCase 仅记录案件结论，不变更审核处罚或实时连接。
func (o *OwnedWorldReports) ResolveCase(ctx context.Context, actor identity.Authenticated, id message.ID, expected uint64,
	disposition report.Disposition, retry message.ID,
) (report.Case, error) {
	var empty report.Case
	if id == (message.ID{}) || retry == (message.ID{}) || expected == 0 || !disposition.Valid() {
		return empty, report.ErrInvalid
	}
	ctx, stop, err := o.reviewContext(ctx, actor)
	if err != nil {
		return empty, err
	}
	defer stop()
	operation := o.reportMAC("case-decide-v1", actor.User.String(), retry.String())
	digest := hash(id.String(), strconv.FormatUint(expected, 10), string(disposition))
	receiptKey := reportOperationKey(o.route, "decision-receipt", operation)
	view, err := o.reviewSnapshot(ctx, actor, reportReviewResolve, id, receiptKey)
	if err != nil {
		return empty, err
	}
	if len(view.receipt) != 0 {
		return o.reviewReplay(view, receiptKey, digest)
	}
	ctx, stop = context.WithDeadline(ctx, view.record.state.ExpiresAt)
	defer stop()
	deadline, _ := ctx.Deadline()
	view.reviewer.until = deadline
	now := time.Now()
	updated, err := view.record.state.Resolve(expected, disposition, now)
	if err != nil {
		return empty, err
	}
	if ctx.Err() != nil || !now.Before(deadline) {
		return empty, report.ErrUnavailable
	}
	casePut := o.exactCase(view.record)
	view.row["revision"], view.row["disposition"], view.row["resolved_at"] =
		protectedUint(updated.Revision), str(string(updated.Disposition)), str(updated.ResolvedAt.Format(time.RFC3339Nano))
	receipt := o.scopeRow(reportOperationKey(o.route, "decision-receipt", operation), worldReportDecisionReceipt)
	receipt["case_id"], receipt["digest"], receipt["revision"], receipt["ttl"] =
		str(updated.ID.String()), str(digest), protectedUint(updated.Revision), protectedUint(protectedCleanupSecond(updated.ExpiresAt))
	tx := []types.TransactWriteItem{o.reviewerCondition(view.reviewer), {Put: &types.Put{
		TableName: casePut.TableName, Item: view.row, ConditionExpression: casePut.ConditionExpression,
		ExpressionAttributeNames: casePut.ExpressionAttributeNames, ExpressionAttributeValues: casePut.ExpressionAttributeValues,
	}}, reportPut(o.cases, receipt), reportPut(o.cases, o.auditCase("resolved", operation, view.reviewer.user, updated, now))}
	written, writeErr := o.client.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{TransactItems: tx}, singleAttempt)
	if ctx.Err() != nil || !time.Now().Before(deadline) {
		return empty, report.ErrUnavailable
	}
	if writeErr == nil && written != nil {
		return updated, nil
	}
	if reportConditional(writeErr, 0, 1) {
		return empty, report.ErrNotFound
	}
	latest, err := o.reviewSnapshot(ctx, actor, reportReviewResolve, id, receiptKey)
	if err != nil {
		return empty, err
	}
	if len(latest.receipt) == 0 && latest.record.state.Revision != expected {
		return empty, report.ErrConflict
	}
	return o.reviewReplay(latest, receiptKey, digest)
}

func (o *OwnedWorldReports) reviewReplay(s reportReviewSnapshot, key map[string]types.AttributeValue, digest string) (report.Case, error) {
	prior := s.receipt
	stored := getString(prior, "digest")
	if len(prior) != 10 || !o.scopedRow(prior, key, worldReportDecisionReceipt) || !validDigest(stored) {
		return report.Case{}, report.ErrUnavailable
	}
	if stored != digest {
		return report.Case{}, report.ErrConflict
	}
	if getString(prior, "case_id") != s.record.state.ID.String() || protectedReadUint(prior["revision"]) != s.record.state.Revision ||
		protectedReadUint(prior["ttl"]) != protectedCleanupSecond(s.record.state.ExpiresAt) {
		return report.Case{}, report.ErrUnavailable
	}
	if !s.record.state.Current(time.Now()) {
		return report.Case{}, report.ErrNotFound
	}
	return s.record.state, nil
}

func reportConditional(err error, from, to int) bool {
	var canceled *types.TransactionCanceledException
	if !errors.As(err, &canceled) {
		return false
	}
	low, high := min(from, len(canceled.CancellationReasons)), min(to, len(canceled.CancellationReasons))
	for _, failure := range canceled.CancellationReasons[low:high] {
		if aws.ToString(failure.Code) == "ConditionalCheckFailed" {
			return true
		}
	}
	return false
}
