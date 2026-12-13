package dynamo

import (
	"context"
	"crypto/hmac"
	"crypto/rand"
	"encoding/base64"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/lqepoch/nexvox/internal/app/identity"
	"github.com/lqepoch/nexvox/internal/domain/message"
	"github.com/lqepoch/nexvox/internal/service/report"
)

const reportQueueLimit = 8

type reportQueueCursor struct {
	after     message.ID
	throughNS string
	untilNS   string
}

func (o *OwnedWorldReports) encodeQueueCursor(c reportQueueCursor, who ownedReportReviewer) string {
	raw := strings.Join([]string{c.after.String(), c.throughNS, c.untilNS}, ".")
	tag := o.reportMAC("case-queue-cursor-v1", who.user.String(), strconv.FormatUint(who.revision, 10), raw)
	return base64.RawURLEncoding.EncodeToString([]byte(raw + "." + tag))
}

func (o *OwnedWorldReports) decodeQueueCursor(raw string, who ownedReportReviewer, now time.Time) (reportQueueCursor, time.Time, bool) {
	var empty reportQueueCursor
	if raw == "" {
		return reportQueueCursor{throughNS: strconv.FormatInt(now.UnixNano(), 10),
			untilNS: strconv.FormatInt(now.Add(30*time.Second).UnixNano(), 10)}, now, true
	}
	if len(raw) > 300 {
		return empty, time.Time{}, false
	}
	wire, err := base64.RawURLEncoding.Strict().DecodeString(raw)
	if err != nil || base64.RawURLEncoding.EncodeToString(wire) != raw {
		return empty, time.Time{}, false
	}
	parts := strings.Split(string(wire), ".")
	if len(parts) != 4 {
		return empty, time.Time{}, false
	}
	after, ie := message.ParseID(parts[0])
	throughNS, te := strconv.ParseInt(parts[1], 10, 64)
	untilNS, ue := strconv.ParseInt(parts[2], 10, 64)
	frozen, until := time.Unix(0, throughNS), time.Unix(0, untilNS)
	expected := o.reportMAC("case-queue-cursor-v1", who.user.String(), strconv.FormatUint(who.revision, 10), strings.Join(parts[:3], "."))
	if ie != nil || te != nil || ue != nil || throughNS <= 0 || frozen.After(now) || !now.Before(until) ||
		!until.Equal(frozen.Add(30*time.Second)) || !hmac.Equal([]byte(parts[3]), []byte(expected)) ||
		after.String() < reportQueueEdge(now.Add(-o.retention)) || after.String() > reportQueueEdge(frozen)+"~" {
		return empty, time.Time{}, false
	}
	return reportQueueCursor{after: after, throughNS: parts[1], untilNS: parts[2]}, frozen, true
}

func reportQueueEdge(t time.Time) string { return fmt.Sprintf("r-%019d-", t.UnixNano()) }

func (o *OwnedWorldReports) queueReviewer(ctx context.Context, actor identity.Authenticated) (ownedReportReviewer, error) {
	out, err := o.client.GetItem(ctx, &dynamodb.GetItemInput{TableName: &o.authority,
		Key: reportReviewerKey(o.route, actor.User), ConsistentRead: aws.Bool(true)}, singleAttempt)
	now := time.Now()
	deadline, _ := ctx.Deadline()
	if err != nil || out == nil || ctx.Err() != nil || !now.Before(deadline) {
		return ownedReportReviewer{}, report.ErrUnavailable
	}
	who, allowed := o.readReviewer(out.Item, actor, reportReviewList, now, deadline)
	if !allowed {
		return ownedReportReviewer{}, report.ErrNotFound
	}
	return who, nil
}

// ListCases reads one bounded base-key page and rechecks the exact operator before releasing metadata.
// ListCases 读取单页有界主键数据，并在释放元数据前重新检查确切的审核员。
func (o *OwnedWorldReports) ListCases(ctx context.Context, actor identity.Authenticated, after string) (report.CasePage, error) {
	var empty report.CasePage
	ctx, stop, err := o.reviewContext(ctx, actor)
	if err != nil {
		return empty, err
	}
	defer stop()
	who, err := o.queueReviewer(ctx, actor)
	if err != nil {
		return empty, err
	}
	now := time.Now()
	cursor, through, valid := o.decodeQueueCursor(after, who, now)
	if !valid {
		return empty, report.ErrInvalid
	}
	values := map[string]types.AttributeValue{
		":pk": str(reportScopePartition(o.route)), ":start": str("CASE#" + reportQueueEdge(now.Add(-o.retention))),
		":end": str("CASE#" + reportQueueEdge(through) + "~"),
	}
	query := &dynamodb.QueryInput{
		TableName: &o.cases, ConsistentRead: aws.Bool(true), Limit: aws.Int32(reportQueueLimit), ScanIndexForward: aws.Bool(false),
		KeyConditionExpression:   aws.String("#pk = :pk AND #sk BETWEEN :start AND :end"),
		ExpressionAttributeNames: map[string]string{"#pk": "pk", "#sk": "sk"}, ExpressionAttributeValues: values,
	}
	if cursor.after != (message.ID{}) {
		query.ExclusiveStartKey = reportCaseKey(o.route, cursor.after)
	}
	page, err := o.client.Query(ctx, query, singleAttempt)
	if err != nil || page == nil || len(page.Items) > reportQueueLimit || ctx.Err() != nil {
		return empty, report.ErrUnavailable
	}
	current, err := o.queueReviewer(ctx, actor)
	if err != nil {
		return empty, err
	}
	if current != who {
		return empty, report.ErrNotFound
	}
	released := time.Now()
	last := cursor.after
	out := report.CasePage{Cases: make([]report.Case, 0, len(page.Items))}
	for _, row := range page.Items {
		id, err := message.ParseID(getString(row, "case_id"))
		if err != nil || last != (message.ID{}) && id.String() >= last.String() {
			return empty, report.ErrUnavailable
		}
		last = id
		item, valid := o.readCase(row, id, released)
		if !valid {
			expiry, err := readReportTime(row, "expires_at")
			if err == nil && !released.Before(expiry) {
				continue
			}
			return empty, report.ErrUnavailable
		}
		if item.state.OpenedAt.After(through) || !strings.HasPrefix(id.String(), reportQueueEdge(item.state.OpenedAt)) {
			return empty, report.ErrUnavailable
		}
		out.Cases = append(out.Cases, item.state)
	}
	if len(page.LastEvaluatedKey) != 0 {
		if len(page.Items) == 0 || !protectedExactKey(page.LastEvaluatedKey, reportCaseKey(o.route, last)) {
			return empty, report.ErrUnavailable
		}
		cursor.after = last
		out.Next = o.encodeQueueCursor(cursor, who)
	}
	if ctx.Err() != nil || !time.Now().Before(who.until) {
		return empty, report.ErrUnavailable
	}
	// Audit even a body-free page without persisting its case IDs, order or cursor.
	// 即使分页不含正文也进行审计，但不保存案件标识、顺序或续页凭据。
	audit := o.scopeRow(reportOperationKey(o.route, "queue-audit", rand.Text()), worldReportAuditSchema)
	audit["action"], audit["actor"] = str("queue_read"), str(who.user.String())
	audit["observed_at"], audit["ttl"] = str(released.UTC().Format(time.RFC3339Nano)), protectedUint(protectedCleanupSecond(released.Add(o.retention)))
	confirm, err := o.client.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{
		TransactItems: []types.TransactWriteItem{o.reviewerCondition(who), reportPut(o.cases, audit)},
	}, singleAttempt)
	if reportConditional(err, 0, 1) {
		return empty, report.ErrNotFound
	}
	if err != nil || confirm == nil || ctx.Err() != nil || !time.Now().Before(who.until) {
		return empty, report.ErrUnavailable
	}
	return out, nil
}
