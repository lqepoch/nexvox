package dynamo

import (
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"time"
	"unicode/utf8"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/lqepoch/nexvox/internal/app/identity"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
	"github.com/lqepoch/nexvox/internal/service/report"
)

const (
	worldReportCaseSchema    = "nexvox-world-report-case-v1"
	worldReportSubmitSchema  = "nexvox-world-report-submit-v1"
	worldReportReceiptSchema = "nexvox-world-report-receipt-v1"
	worldReportAuditSchema   = "nexvox-world-report-audit-v1"
	worldReportDedupeSchema  = "nexvox-world-report-dedupe-v1"
)

// OwnedWorldReports binds reporting to one exact World and a separate restricted case store.
// OwnedWorldReports 将举报绑定到一个确切世界及独立受限的案件存储。
type OwnedWorldReports struct {
	client                 ownedReportClient
	authority, chat, cases string
	route                  channel.WorldChannelKey
	key                    [32]byte
	from                   time.Time
	retention              time.Duration
}

type ownedReportClient interface {
	SessionAuthorityClient
	Query(context.Context, *dynamodb.QueryInput, ...func(*dynamodb.Options)) (*dynamodb.QueryOutput, error)
}

// NewOwnedWorldReports configures an existing store; it never provisions tables or grants.
// NewOwnedWorldReports 配置现有存储，不创建数据表或授权。
func NewOwnedWorldReports(client ownedReportClient, authority, chat, cases string, route channel.WorldChannelKey,
	key [32]byte, from time.Time, retention time.Duration,
) (*OwnedWorldReports, error) {
	if client == nil || !validTable(authority) || !validTable(chat) || !validTable(cases) ||
		authority == chat || authority == cases || chat == cases || !route.Valid() || key == ([32]byte{}) ||
		from.IsZero() || retention <= 0 || retention > report.MaxCaseLifetime {
		return nil, report.ErrInvalid
	}
	return &OwnedWorldReports{client: client, authority: authority, chat: chat, cases: cases,
		route: route, key: key, from: from.UTC(), retention: retention}, nil
}

// Submit pins the reporter to the sealed session. Caller-selected actors are never accepted.
// Submit 将举报人绑定到密封会话，不接受调用者指定的主体。
func (o *OwnedWorldReports) Submit(ctx context.Context, ref identity.SessionReference, cmd report.Command) (message.ID, error) {
	if o == nil || ctx == nil || cmd.Target.Route != o.route {
		return message.ID{}, report.ErrNotFound
	}
	view, err := ref.WorldHistoryFence(ctx, o.route)
	if errors.Is(err, identity.ErrUnauthenticated) {
		return message.ID{}, report.ErrNotFound
	}
	if err != nil {
		return message.ID{}, report.ErrUnavailable
	}
	lookup, session, limit, ok := view.StorageSnapshot(o.route)
	digest, tenant, account := lookup.Keys()
	if !ok || digest == (identity.SessionDigest{}) || !time.Now().Before(limit) || session.Actor.Account != account || tenant != o.route.Tenant() {
		return message.ID{}, report.ErrNotFound
	}
	bounded, stop := context.WithDeadline(ctx, limit)
	defer stop()
	attempt := &reportSubmitAttempt{owner: o, digest: digest, session: session, deadline: limit}
	service, err := report.New(attempt, o.key, 2*time.Second)
	if err != nil {
		return message.ID{}, report.ErrUnavailable
	}
	return service.Apply(bounded, report.Actor{Tenant: tenant, Subject: account.String(), Generation: session.Actor.Generation}, cmd)
}

type reportSubmitAttempt struct {
	owner    *OwnedWorldReports
	digest   identity.SessionDigest
	session  identity.IssuedSession
	deadline time.Time
}

type worldReportSubmitSnapshot struct {
	source  protectedWorldEvidenceFence
	grant   uint64
	body    string
	receipt map[string]types.AttributeValue
}

func reportScopePartition(route channel.WorldChannelKey) string {
	return "report-cases#" + hash(route.Tenant().String(), route.World().String(), route.Channel().String())
}

func reportCaseKey(route channel.WorldChannelKey, id message.ID) map[string]types.AttributeValue {
	return map[string]types.AttributeValue{"pk": str(reportScopePartition(route)), "sk": str("CASE#" + id.String())}
}

func reportSubmitGrantKey(route channel.WorldChannelKey, user identity.UserID) map[string]types.AttributeValue {
	return map[string]types.AttributeValue{"pk": str("report-submit#" + hash(reportScopePartition(route), user.String())), "sk": str("v1")}
}

func reportOperationKey(route channel.WorldChannelKey, kind, operation string) map[string]types.AttributeValue {
	return map[string]types.AttributeValue{"pk": str("report-" + kind + "#" + hash(reportScopePartition(route), operation)), "sk": str("v1")}
}

func reportAuditKey(route channel.WorldChannelKey, id message.ID, kind, operation string) map[string]types.AttributeValue {
	return map[string]types.AttributeValue{"pk": str("report-audit#" + hash(reportScopePartition(route), id.String())),
		"sk": str(kind + "#" + operation)}
}

func reportPut(table string, row map[string]types.AttributeValue) types.TransactWriteItem {
	return types.TransactWriteItem{Put: &types.Put{TableName: &table, Item: row,
		ConditionExpression: aws.String("attribute_not_exists(#pk)"), ExpressionAttributeNames: map[string]string{"#pk": "pk"}}}
}

func reportDedupePut(table string, row map[string]types.AttributeValue, now time.Time) types.TransactWriteItem {
	return types.TransactWriteItem{Put: &types.Put{
		TableName: &table, Item: row,
		ConditionExpression:      aws.String("attribute_not_exists(#pk) OR (#schema = :schema AND #ttl <= :now)"),
		ExpressionAttributeNames: map[string]string{"#pk": "pk", "#schema": "schema", "#ttl": "ttl"},
		ExpressionAttributeValues: map[string]types.AttributeValue{
			":schema": str(worldReportDedupeSchema), ":now": protectedInt(now.Unix()),
		},
	}}
}

func (o *OwnedWorldReports) scopeRow(key map[string]types.AttributeValue, schema string) map[string]types.AttributeValue {
	key["schema"], key["tenant"], key["world"], key["channel"] = str(schema), str(o.route.Tenant().String()), str(o.route.World().String()), str(o.route.Channel().String())
	return key
}

func (o *OwnedWorldReports) scopedRow(row, key map[string]types.AttributeValue, schema string) bool {
	return protectedExactKey(row, key) && getString(row, "schema") == schema &&
		getString(row, "tenant") == o.route.Tenant().String() && getString(row, "world") == o.route.World().String() &&
		getString(row, "channel") == o.route.Channel().String()
}

func (o *OwnedWorldReports) dedupe(user identity.UserID, target message.ID) string {
	return o.reportMAC("report-target-v1", user.String(), target.String())
}

func (o *OwnedWorldReports) reportMAC(domain string, values ...string) string {
	mac := hmac.New(sha256.New, o.key[:])
	fields := append([]string{domain, reportScopePartition(o.route)}, values...)
	_, _ = mac.Write([]byte(hash(fields...)))
	return hex.EncodeToString(mac.Sum(nil))
}

func (a *reportSubmitAttempt) snapshot(ctx context.Context, target message.ID, receiptKey map[string]types.AttributeValue) (worldReportSubmitSnapshot, error) {
	o, actor := a.owner, a.session.Actor
	var empty worldReportSubmitSnapshot
	get := func(table string, key map[string]types.AttributeValue) types.TransactGetItem {
		return types.TransactGetItem{Get: &types.Get{TableName: &table, Key: key}}
	}
	s, b := protectedSessionKey(a.digest), protectedBindingKey(actor.Tenant, actor.Account)
	k, g := protectedWorldSubscriptionKey(o.route), reportSubmitGrantKey(o.route, actor.Account)
	source := protectedWorldEvidenceGet(o.chat, o.route, target)
	source.Get.ExpressionAttributeNames["#body"] = "body"
	source.Get.ProjectionExpression = aws.String(aws.ToString(source.Get.ProjectionExpression) + ",#body")
	items := []types.TransactGetItem{get(o.authority, s), get(o.authority, b), get(o.authority, k),
		get(o.authority, protectedWorldHistoryGrantKey(o.route)), get(o.authority, g), source}
	if receiptKey != nil {
		items = append(items, get(o.cases, receiptKey))
	}
	result, err := o.client.TransactGetItems(ctx, &dynamodb.TransactGetItemsInput{TransactItems: items}, singleAttempt)
	now := time.Now()
	if err != nil || result == nil || len(result.Responses) != len(items) || ctx.Err() != nil || !now.Before(a.deadline) {
		return empty, report.ErrUnavailable
	}
	rows := result.Responses
	session, se := readIssuedSession(rows[0].Item, s)
	binding, be := readProtectedBinding(rows[1].Item, b)
	audience, ae := readProtectedWorldAudience(rows[2].Item, o.route, k)
	grant := rows[4].Item
	flag, enabled := grant["allowed"].(*types.AttributeValueMemberBOOL)
	revision := protectedReadUint(grant["revision"])
	if se != nil || be != nil || ae != nil || session != a.session || !binding.Active || binding.Actor != actor ||
		binding.ValidUntil.Before(a.deadline) || !audience.Enabled || !o.scopedRow(grant, g, worldReportSubmitSchema) ||
		len(grant) != 9 || !enabled || flag == nil || !flag.Value || getString(grant, "account") != actor.Account.String() || revision == 0 {
		return empty, report.ErrNotFound
	}
	from := o.from
	if floor := now.Add(-time.Hour); from.Before(floor) {
		from = floor
	}
	evidence, ok := readProtectedWorldEvidenceFence(protectedWorldAudienceFence{route: o.route, revision: audience.Revision},
		target, from, now, rows[3].Item, rows[5].Item)
	body, bodyOK := rows[5].Item["body"].(*types.AttributeValueMemberS)
	if !ok || !bodyOK || body == nil || !utf8.ValidString(body.Value) || len(body.Value) > maxBodyBytes {
		return empty, report.ErrNotFound
	}
	out := worldReportSubmitSnapshot{source: evidence, grant: revision, body: body.Value}
	if receiptKey != nil {
		out.receipt = rows[6].Item
	}
	return out, nil
}

func (a *reportSubmitAttempt) CommitAuthorizedReport(ctx context.Context, prepared report.Prepared) (report.CommitReceipt, error) {
	var empty report.CommitReceipt
	o, actor := a.owner, a.session.Actor
	target, intent := prepared.Target(), prepared.Audit()
	if ctx == nil || ctx.Err() != nil || prepared.Actor() != (report.Actor{Tenant: actor.Tenant, Subject: actor.Account.String(), Generation: actor.Generation}) ||
		target.Route != o.route || target.ID == (message.ID{}) || intent.Action != report.Submit || !prepared.Reason().Valid() {
		return empty, report.ErrNotFound
	}
	deadline, bounded := ctx.Deadline()
	if !bounded {
		return empty, report.ErrUnavailable
	}
	if deadline.Before(a.deadline) {
		a.deadline = deadline
	}
	snapshot, err := a.snapshot(ctx, target.ID, nil)
	if err != nil {
		return empty, err
	}
	now := time.Now().UTC()
	if ctx.Err() != nil || !now.Before(a.deadline) {
		return empty, report.ErrUnavailable
	}
	id, err := message.ParseID(fmt.Sprintf("r-%019d-%s", now.UnixNano(), rand.Text()))
	if err != nil {
		return empty, report.ErrUnavailable
	}
	operation := hex.EncodeToString(intent.Operation[:])
	digest := prepared.Digest()
	digestText := hex.EncodeToString(digest[:])
	expiry := now.Add(o.retention)
	receiptKey := reportOperationKey(o.route, "receipt", operation)
	row := o.scopeRow(reportCaseKey(o.route, id), worldReportCaseSchema)
	row["case_id"], row["target"], row["reason"], row["revision"] = str(id.String()), str(target.ID.String()), str(string(prepared.Reason())), protectedUint(1)
	row["opened_at"], row["expires_at"], row["ttl"] = str(now.Format(time.RFC3339Nano)), str(expiry.Format(time.RFC3339Nano)), protectedUint(protectedCleanupSecond(expiry))
	row["evidence_at"], row["evidence_audience"], row["evidence_digest"] = str(snapshot.source.accepted), protectedUint(snapshot.source.audience.revision), str(hash(snapshot.body))
	receipt := o.scopeRow(reportOperationKey(o.route, "receipt", operation), worldReportReceiptSchema)
	receipt["case_id"], receipt["digest"], receipt["expires_at"], receipt["ttl"] = row["case_id"], str(digestText), row["expires_at"], row["ttl"]
	audit := o.scopeRow(reportAuditKey(o.route, id, "submitted", operation), worldReportAuditSchema)
	audit["case_id"], audit["action"], audit["observed_at"], audit["ttl"] = row["case_id"], str("submitted"), row["opened_at"], row["ttl"]
	dedupe := o.scopeRow(reportOperationKey(o.route, "target-fence", o.dedupe(actor.Account, target.ID)), worldReportDedupeSchema)
	dedupe["case_id"], dedupe["ttl"] = row["case_id"], row["ttl"]
	items := protectedSessionConditions(o.authority, a.digest, a.session, a.deadline)
	items = append(items, snapshot.source.audience.condition(o.authority), a.submitGrantCondition(snapshot.grant))
	fence := snapshot.source.conditions(o.authority, o.chat)
	targetCheck := fence[1].ConditionCheck
	targetCheck.ConditionExpression = aws.String(aws.ToString(targetCheck.ConditionExpression) + " AND #body = :body")
	targetCheck.ExpressionAttributeNames["#body"], targetCheck.ExpressionAttributeValues[":body"] = "body", str(snapshot.body)
	items = append(items, fence...)
	items = append(items, reportPut(o.cases, row), reportPut(o.cases, receipt), reportPut(o.cases, audit), reportDedupePut(o.cases, dedupe, now))
	if ctx.Err() != nil || !time.Now().Before(a.deadline) {
		return empty, report.ErrUnavailable
	}
	out, writeErr := o.client.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{TransactItems: items}, singleAttempt)
	if ctx.Err() != nil || !time.Now().Before(a.deadline) {
		return empty, report.ErrUnavailable
	}
	if writeErr == nil && out != nil {
		return report.CommitReceipt{Operation: intent.Operation, Digest: digest, ReportID: id}, nil
	}
	var rejected *types.TransactionCanceledException
	targetAlreadyReported := false
	if errors.As(writeErr, &rejected) {
		for _, reason := range rejected.CancellationReasons[:min(len(rejected.CancellationReasons), 6)] {
			if aws.ToString(reason.Code) == "ConditionalCheckFailed" {
				return empty, report.ErrNotFound
			}
		}
		last := len(items) - 1
		targetAlreadyReported = len(rejected.CancellationReasons) > last &&
			aws.ToString(rejected.CancellationReasons[last].Code) == "ConditionalCheckFailed"
	}
	confirmed, err := a.snapshot(ctx, target.ID, receiptKey)
	if err != nil {
		return empty, err
	}
	prior := confirmed.receipt
	if len(prior) == 0 && targetAlreadyReported {
		return empty, report.ErrConflict
	}
	if !o.scopedRow(prior, receiptKey, worldReportReceiptSchema) || len(prior) != 10 {
		return empty, report.ErrUnavailable
	}
	currentUntil, timeErr := time.Parse(time.RFC3339Nano, getString(prior, "expires_at"))
	if timeErr != nil || !time.Now().Before(currentUntil) {
		return empty, report.ErrNotFound
	}
	return replayReportReceipt(prior, intent, digest, digestText)
}

func replayReportReceipt(row map[string]types.AttributeValue, intent report.AuditIntent,
	digest [32]byte, text string,
) (report.CommitReceipt, error) {
	id, err := message.ParseID(getString(row, "case_id"))
	stored := getString(row, "digest")
	if err != nil || !validDigest(stored) {
		return report.CommitReceipt{}, report.ErrUnavailable
	}
	if stored != text {
		return report.CommitReceipt{}, report.ErrConflict
	}
	return report.CommitReceipt{Operation: intent.Operation, Digest: digest, ReportID: id}, nil
}

func (a *reportSubmitAttempt) submitGrantCondition(revision uint64) types.TransactWriteItem {
	o, user := a.owner, a.session.Actor.Account
	return types.TransactWriteItem{ConditionCheck: &types.ConditionCheck{
		TableName: &o.authority, Key: reportSubmitGrantKey(o.route, user),
		ConditionExpression:      aws.String("#s = :s AND #t = :t AND #w = :w AND #c = :c AND #a = :a AND #r = :r AND #e = :e"),
		ExpressionAttributeNames: map[string]string{"#s": "schema", "#t": "tenant", "#w": "world", "#c": "channel", "#a": "account", "#r": "revision", "#e": "allowed"},
		ExpressionAttributeValues: map[string]types.AttributeValue{
			":s": str(worldReportSubmitSchema), ":t": str(o.route.Tenant().String()), ":w": str(o.route.World().String()),
			":c": str(o.route.Channel().String()), ":a": str(user.String()), ":r": protectedUint(revision), ":e": &types.AttributeValueMemberBOOL{Value: true},
		},
	}}
}
