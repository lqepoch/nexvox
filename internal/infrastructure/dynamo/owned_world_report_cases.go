package dynamo

import (
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/lqepoch/nexvox/internal/app/identity"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
	"github.com/lqepoch/nexvox/internal/service/report"
)

const worldReportReviewerSchema = "nexvox-world-report-reviewer-v1"

type reportReviewerAction string

const (
	reportReviewList    reportReviewerAction = "list_cases"
	reportReviewInspect reportReviewerAction = "view_evidence"
	reportReviewResolve reportReviewerAction = "resolve_case"
)

type ownedWorldReportCase struct {
	state    report.Case
	target   message.ID
	stamp    string
	audience uint64
	digest   string
}

func (o *OwnedWorldReports) readCase(row map[string]types.AttributeValue, id message.ID, now time.Time) (ownedWorldReportCase, bool) {
	var empty ownedWorldReportCase
	if id == (message.ID{}) || !o.scopedRow(row, reportCaseKey(o.route, id), worldReportCaseSchema) || getString(row, "case_id") != id.String() {
		return empty, false
	}
	opened, oe := readReportTime(row, "opened_at")
	expiry, ee := readReportTime(row, "expires_at")
	targetTime, te := readReportTime(row, "evidence_at")
	target, ie := message.ParseID(getString(row, "target"))
	state := report.Case{ID: id, Reason: report.Reason(getString(row, "reason")), Revision: protectedReadUint(row["revision"]),
		OpenedAt: opened, ExpiresAt: expiry}
	size := 16
	if state.Revision == 2 {
		var re error
		state.ResolvedAt, re = readReportTime(row, "resolved_at")
		if re != nil {
			return empty, false
		}
		state.Disposition = report.Disposition(getString(row, "disposition"))
		size += 2
	}
	digest := getString(row, "evidence_digest")
	audience := protectedReadUint(row["evidence_audience"])
	if oe != nil || ee != nil || te != nil || ie != nil || len(row) != size || targetTime.After(opened) ||
		!state.Current(now) || !validDigest(digest) || audience == 0 || protectedReadUint(row["ttl"]) != protectedCleanupSecond(expiry) {
		return empty, false
	}
	return ownedWorldReportCase{state: state, target: target, stamp: targetTime.UTC().Format(time.RFC3339Nano), digest: digest, audience: audience}, true
}

func readReportTime(row map[string]types.AttributeValue, key string) (time.Time, error) {
	raw := getString(row, key)
	at, err := time.Parse(time.RFC3339Nano, raw)
	if err != nil || at.IsZero() || raw != at.UTC().Format(time.RFC3339Nano) {
		return time.Time{}, report.ErrUnavailable
	}
	return at, nil
}

func reportReviewerKey(route channel.WorldChannelKey, user identity.UserID) map[string]types.AttributeValue {
	return map[string]types.AttributeValue{"pk": str("report-reviewer#" + hash(reportScopePartition(route), user.String())), "sk": str("v1")}
}

type ownedReportReviewer struct {
	user     identity.UserID
	revision uint64
	action   reportReviewerAction
	until    time.Time
}

func (o *OwnedWorldReports) readReviewer(row map[string]types.AttributeValue, authorized identity.Authenticated,
	action reportReviewerAction, now, deadline time.Time,
) (ownedReportReviewer, bool) {
	var empty ownedReportReviewer
	switch action {
	case reportReviewList, reportReviewInspect, reportReviewResolve:
	default:
		return empty, false
	}
	if authorized.Tenant != o.route.Tenant() || authorized.User.String() == "" || !now.Before(deadline) ||
		authorized.ExpiresAt.Before(deadline) || !o.scopedRow(row, reportReviewerKey(o.route, authorized.User), worldReportReviewerSchema) ||
		len(row) != 12 || getString(row, "account") != authorized.User.String() {
		return empty, false
	}
	for _, k := range []reportReviewerAction{reportReviewList, reportReviewInspect, reportReviewResolve} {
		flag, ok := row[string(k)].(*types.AttributeValueMemberBOOL)
		if !ok || flag == nil || k == action && !flag.Value {
			return empty, false
		}
	}
	revision, validNS := protectedReadUint(row["revision"]), protectedReadUint(row["valid_ns"])
	if revision == 0 || validNS < uint64(deadline.UnixNano()) {
		return empty, false
	}
	return ownedReportReviewer{user: authorized.User, revision: revision, action: action, until: deadline}, true
}

func (o *OwnedWorldReports) reviewerCondition(view ownedReportReviewer) types.TransactWriteItem {
	return types.TransactWriteItem{ConditionCheck: &types.ConditionCheck{
		TableName: &o.authority, Key: reportReviewerKey(o.route, view.user),
		ConditionExpression:      aws.String("#s = :s AND #t = :t AND #w = :w AND #c = :c AND #a = :a AND #r = :r AND #e = :e AND #v >= :v"),
		ExpressionAttributeNames: map[string]string{"#s": "schema", "#t": "tenant", "#w": "world", "#c": "channel", "#a": "account", "#r": "revision", "#e": string(view.action), "#v": "valid_ns"},
		ExpressionAttributeValues: map[string]types.AttributeValue{
			":s": str(worldReportReviewerSchema), ":t": str(o.route.Tenant().String()), ":w": str(o.route.World().String()),
			":c": str(o.route.Channel().String()), ":a": str(view.user.String()), ":r": protectedUint(view.revision),
			":e": &types.AttributeValueMemberBOOL{Value: true}, ":v": protectedInt(view.until.UnixNano()),
		},
	}}
}
