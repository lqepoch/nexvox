package dynamo

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/cognitoidentityprovider"
	cognitotypes "github.com/aws/aws-sdk-go-v2/service/cognitoidentityprovider/types"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	httpapi "github.com/lqepoch/nexvox/internal/api/http"
	"github.com/lqepoch/nexvox/internal/app/identity"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
	"github.com/lqepoch/nexvox/internal/service/report"
	"github.com/lqepoch/nexvox/tests/integration/dynamo/localfixture"
)

type ownedReportFixture struct {
	config   map[string]any
	operator *emulatorAccessToken
	second   *emulatorAccessToken
	user     identity.UserID
	cases    string
}

func seedOwnedReportReview(t *testing.T, ctx context.Context, db *dynamodb.Client, authority string,
	route channel.WorldChannelKey, player identity.UserID, login *emulatorAccessToken,
) ownedReportFixture {
	t.Helper()
	const resource, scope = "nexvox-owned-review", "nexvox-owned-review/cases"
	client := cognitoidentityprovider.NewFromConfig(login.emulator.SDK())
	if _, err := client.CreateResourceServer(ctx, &cognitoidentityprovider.CreateResourceServerInput{
		UserPoolId: aws.String(login.poolID), Identifier: aws.String(resource), Name: aws.String("Owned case review"),
		Scopes: []cognitotypes.ResourceServerScopeType{{ScopeName: aws.String("cases"), ScopeDescription: aws.String("Owned operator case review")}},
	}); err != nil {
		t.Fatal("could not provision owned operator scope", err)
	}
	app, err := client.CreateUserPoolClient(ctx, &cognitoidentityprovider.CreateUserPoolClientInput{
		UserPoolId: aws.String(login.poolID), ClientName: aws.String("nexvox-owned-operator"), GenerateSecret: false,
		AllowedOAuthFlowsUserPoolClient: true, AllowedOAuthFlows: []cognitotypes.OAuthFlowType{cognitotypes.OAuthFlowTypeCode},
		AllowedOAuthScopes: []string{"openid", scope}, CallbackURLs: []string{testCognitoCallback},
		SupportedIdentityProviders: []string{"COGNITO"},
	})
	if err != nil || app == nil || app.UserPoolClient == nil || aws.ToString(app.UserPoolClient.ClientId) == "" {
		t.Fatal("could not provision owned operator app", err)
	}
	operator := ownedEmulatorScopedUser(t, login.emulator, login.poolID, aws.ToString(app.UserPoolClient.ClientId), "nexvox-case-operator", scope)
	secondOperator := ownedEmulatorScopedUser(t, login.emulator, login.poolID, aws.ToString(app.UserPoolClient.ClientId), "nexvox-case-other-operator", scope)
	operatorDirectory, cases := localfixture.Table(t, ctx, db), localfixture.Table(t, ctx, db)
	user, _ := identity.ParseUserID("owned-case-reviewer")
	secondUser, _ := identity.ParseUserID("owned-case-other-reviewer")
	active := &types.AttributeValueMemberBOOL{Value: true}
	expires := protectedInt(time.Now().Add(2 * time.Minute).UnixNano())
	bound := OwnedWorldReports{route: route}
	grant := bound.scopeRow(reportSubmitGrantKey(route, player), worldReportSubmitSchema)
	grant["account"], grant["revision"], grant["allowed"] = str(player.String()), protectedUint(1), active
	seed := func(table string, row map[string]types.AttributeValue) {
		t.Helper()
		if _, err := db.PutItem(ctx, &dynamodb.PutItemInput{TableName: &table, Item: row}); err != nil {
			t.Fatal("could not seed owned case authority", err)
		}
	}
	seed(authority, grant)
	for account, reviewerLogin := range map[identity.UserID]*emulatorAccessToken{user: operator, secondUser: secondOperator} {
		external := identity.IssuerSubject{Issuer: reviewerLogin.identity.Issuer, Subject: reviewerLogin.identity.Subject}
		dir := cognitoBindingKey(external)
		dir["schema"], dir["issuer"], dir["subject"] = str(cognitoBindingSchema), str(external.Issuer), str(external.Subject)
		dir["tenant"], dir["account"], dir["active"], dir["valid_ns"] = str(route.Tenant().String()), str(account.String()), active, expires
		reviewer := bound.scopeRow(reportReviewerKey(route, account), worldReportReviewerSchema)
		reviewer["account"], reviewer["revision"], reviewer["valid_ns"] = str(account.String()), protectedUint(1), expires
		for _, a := range []reportReviewerAction{reportReviewList, reportReviewInspect, reportReviewResolve} {
			reviewer[string(a)] = active
		}
		seed(operatorDirectory, dir)
		seed(authority, reviewer)
	}
	history, err := NewProtectedWorldGrantOwner(authority, route, WorldGrantHistory, db)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := history.Set(ctx, 0, true); err != nil {
		t.Fatal("could not provision independent history permission", err)
	}
	var secret [32]byte
	if _, err := rand.Read(secret[:]); err != nil {
		t.Fatal(err)
	}
	key := base64.RawURLEncoding.EncodeToString(secret[:])
	clear(secret[:])
	return ownedReportFixture{operator: operator, second: secondOperator, user: user, cases: cases, config: map[string]any{
		"cases_table": cases, "operator_directory_table": operatorDirectory,
		"operator_client_id": operator.clientID, "operator_scope": scope, "case_key": key, "retention_seconds": 3600,
	}}
}

func verifyFormalWorldReport(t *testing.T, ctx context.Context, db *dynamodb.Client, authority string, route channel.WorldChannelKey,
	player, playerAccess, target string, post func(string, string, string, string, int) map[string]any, fixture ownedReportFixture,
	client *http.Client, address string, ca []byte,
) {
	t.Helper()
	const playerPath, control = httpapi.WorldReportPath, httpapi.WorldReportControlPath
	operator := fixture.operator.token
	input := func(value map[string]any) string {
		bytes, err := json.Marshal(value)
		if err != nil {
			t.Fatal(err)
		}
		return string(bytes)
	}
	payload := input(map[string]any{"messageId": target, "reason": string(report.Spam), "consent": true})
	post(playerPath, player, "without-consent", input(map[string]any{"messageId": target, "reason": string(report.Spam), "consent": false}), http.StatusBadRequest)
	post(playerPath, operator, "operator-not-player", payload, http.StatusUnauthorized)
	post(control+"/list", playerAccess, "", "{}", http.StatusUnauthorized)
	id, _ := post(playerPath, player, "owned-submit", payload, http.StatusAccepted)["reportId"].(string)
	caseID, err := message.ParseID(id)
	if err != nil || post(playerPath, player, "owned-submit", payload, http.StatusAccepted)["reportId"] != id {
		t.Fatal("the player did not receive a stable exact report receipt", err)
	}
	post(playerPath, player, "owned-duplicate", payload, http.StatusConflict)
	post(playerPath, player, "owned-submit", input(map[string]any{"messageId": target, "reason": string(report.Other), "consent": true}), http.StatusConflict)
	queue, _ := post(control+"/list", operator, "", "{}", http.StatusOK)["cases"].([]any)
	if len(queue) != 1 {
		t.Fatal("the scoped visible case queue did not return its exact case")
	}
	meta, _ := queue[0].(map[string]any)
	if meta["caseId"] != id || meta["reason"] != string(report.Spam) || meta["body"] != nil || meta["target"] != nil {
		t.Fatal("case queue disclosed evidence or omitted the exact case")
	}
	post(control+"/evidence", operator, "", `{"caseId":"unknown-case"}`, http.StatusNotFound)
	selectCase := input(map[string]any{"caseId": id})
	evidence := post(control+"/evidence", operator, "", selectCase, http.StatusOK)
	if evidence["messageId"] != target || evidence["body"] != "native command exact body" || len(evidence) != 3 {
		t.Fatal("operator evidence was not the exact immutable message")
	}
	if entry := os.Getenv("NEXVOX_WORLD_REPORT_SDK_ENTRY"); entry != "" {
		runFormalSDK(t, ctx, entry, os.Getenv("NEXVOX_WORLD_REPORT_NODE"), ca, map[string]string{
			"origin": "https://" + address, "player": player, "operator": operator, "target": target, "caseId": id,
		}, "The compiled TypeScript SDK kept player and operator tokens separate and opened audited evidence")
	}
	decision := input(map[string]any{"caseId": id, "expectedRevision": 1, "disposition": string(report.InsufficientEvidence)})
	closed := post(control+"/resolve", operator, "owned-resolution", decision, http.StatusOK)
	if closed["revision"] != float64(2) || closed["disposition"] != string(report.InsufficientEvidence) ||
		post(control+"/resolve", operator, "owned-resolution", decision, http.StatusOK)["revision"] != float64(2) {
		t.Fatal("terminal disposition or its exact replay was not stable")
	}
	post(control+"/resolve", operator, "other-resolution", decision, http.StatusConflict)
	row, err := db.GetItem(ctx, &dynamodb.GetItemInput{TableName: &fixture.cases, Key: reportCaseKey(route, caseID), ConsistentRead: aws.Bool(true)})
	if err != nil || row == nil || row.Item["body"] != nil || getString(row.Item, "evidence_digest") != hash("native command exact body") {
		t.Fatal("case storage copied body or failed to pin exact evidence", err)
	}
	auditRows, err := db.Query(ctx, &dynamodb.QueryInput{TableName: &fixture.cases, ConsistentRead: aws.Bool(true), Limit: aws.Int32(8),
		KeyConditionExpression: aws.String("#pk = :pk"), ExpressionAttributeNames: map[string]string{"#pk": "pk"},
		ExpressionAttributeValues: map[string]types.AttributeValue{":pk": reportAuditKey(route, caseID, "", "")["pk"]}})
	if err != nil || auditRows == nil || len(auditRows.LastEvaluatedKey) != 0 {
		t.Fatal("could not read the exact bounded proof audit", err)
	}
	observed := make(map[string]int)
	for _, audit := range auditRows.Items {
		action := getString(audit, "action")
		observed[action]++
		if getString(audit, "case_id") != id || audit["body"] != nil ||
			(action != "submitted" && getString(audit, "actor") != fixture.user.String()) {
			t.Fatal("the case audit did not preserve privacy and exact operator attribution")
		}
	}
	if len(observed) != 3 || observed["submitted"] != 1 || observed["resolved"] != 1 || observed["evidence_viewed"] < 1 {
		t.Fatal("the actual case audit did not witness each action exactly as expected")
	}
	if browser := os.Getenv("NEXVOX_WORLD_REPORT_BROWSER_ENTRY"); browser != "" {
		const text = "owned example: <b>literal evidence</b>"
		plain, _ := post("/v1/tenants/command-tenant/worlds/command-world/channels/command-room/messages", player, "owned-browser-source",
			input(map[string]any{"body": text}), http.StatusAccepted)["messageId"].(string)
		browserCase, _ := post(playerPath, player, "owned-browser-report",
			input(map[string]any{"messageId": plain, "reason": string(report.Harassment), "consent": true}), http.StatusAccepted)["reportId"].(string)
		cert, err := x509.ParseCertificate(ca)
		if err != nil || browserCase == "" {
			t.Fatal("could not pin browser against the owned loopback fixture", err)
		}
		pin := sha256.Sum256(cert.RawSubjectPublicKeyInfo)
		runFormalSDKWithBudget(t, ctx, browser, os.Getenv("NEXVOX_WORLD_REPORT_NODE"), ca, map[string]string{
			"origin": "https://" + address, "operator": operator, "caseId": browserCase, "body": text,
			"pin": base64.StdEncoding.EncodeToString(pin[:]), "chromium": os.Getenv("NEXVOX_WORLD_REPORT_CHROMIUM"),
		}, "Chromium reviewed exact evidence as text, recorded a disposition and cleared the reviewer session", 15*time.Second)
		after, _ := post(control+"/list", operator, "", "{}", http.StatusOK)["cases"].([]any)
		found := false
		for _, item := range after {
			result, _ := item.(map[string]any)
			found = found || result["caseId"] == browserCase && result["revision"] == float64(2)
		}
		if !found {
			t.Fatal("Chromium did not commit the fixture's terminal disposition")
		}
	}
	otherSource, _ := post("/v1/tenants/command-tenant/worlds/command-world/channels/command-room/messages", player, "owned-racing-source",
		input(map[string]any{"body": "independent moderator race"}), http.StatusAccepted)["messageId"].(string)
	racingCase, _ := post(playerPath, player, "owned-racing-report",
		input(map[string]any{"messageId": otherSource, "reason": string(report.Threat), "consent": true}), http.StatusAccepted)["reportId"].(string)
	verifyFormalReportResolutionRace(t, ctx, client, address, racingCase, fixture.operator.token, fixture.second.token)
	verifyFormalReportQueue(t, ctx, db, route, fixture, target, post)
	key := reportReviewerKey(route, fixture.user)
	if _, err := db.UpdateItem(ctx, &dynamodb.UpdateItemInput{TableName: &authority, Key: key,
		UpdateExpression:          aws.String("SET #revision = :revision, #permission = :permission"),
		ExpressionAttributeNames:  map[string]string{"#revision": "revision", "#permission": string(reportReviewInspect)},
		ExpressionAttributeValues: map[string]types.AttributeValue{":revision": protectedUint(2), ":permission": &types.AttributeValueMemberBOOL{Value: false}},
	}); err != nil {
		t.Fatal(err)
	}
	post(control+"/evidence", operator, "", selectCase, http.StatusNotFound)
	post(control+"/list", operator, "", "{}", http.StatusOK)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "https://"+address+control+"/console", nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	markup, err := io.ReadAll(io.LimitReader(resp.Body, 16*1024))
	if err != nil || resp.StatusCode != http.StatusOK || !strings.Contains(resp.Header.Get("Content-Security-Policy"), "frame-ancestors 'none'") ||
		!strings.Contains(string(markup), "View audited evidence") || strings.Contains(string(markup), "native command exact body") {
		t.Fatal("local operator console did not preserve the public-asset boundary")
	}
	t.Log("Distinct Cognito player and operator completed durable report, scoped evidence review and exact resolution; revoked evidence access denied")
}

func verifyFormalReportQueue(t *testing.T, ctx context.Context, db *dynamodb.Client, route channel.WorldChannelKey,
	fixture ownedReportFixture, target string, post func(string, string, string, string, int) map[string]any,
) {
	t.Helper()
	const list = httpapi.WorldReportControlPath + "/list"
	historyScope := OwnedWorldReports{route: route}
	now := time.Now().UTC().Add(-time.Minute)
	for i := range 9 {
		opened := now.Add(-time.Duration(i) * time.Second)
		expires := opened.Add(time.Hour)
		id, err := message.ParseID(reportQueueEdge(opened) + fmt.Sprintf("pagination-accepted-%d", i))
		if err != nil {
			t.Fatal(err)
		}
		row := historyScope.scopeRow(reportCaseKey(route, id), worldReportCaseSchema)
		row["case_id"], row["target"], row["reason"], row["revision"] = str(id.String()), str(target), str(string(report.Spam)), protectedUint(1)
		row["opened_at"], row["expires_at"], row["ttl"] = str(opened.Format(time.RFC3339Nano)), str(expires.Format(time.RFC3339Nano)), protectedUint(protectedCleanupSecond(expires))
		row["evidence_at"], row["evidence_audience"], row["evidence_digest"] = str(opened.Format(time.RFC3339Nano)), protectedUint(2), str(hash("paging metadata only"))
		if _, err := db.PutItem(ctx, &dynamodb.PutItemInput{TableName: &fixture.cases, Item: row}); err != nil {
			t.Fatal("could not seed scoped pagination metadata", err)
		}
	}
	first := post(list, fixture.operator.token, "", "{}", http.StatusOK)
	next, _ := first["next"].(string)
	items, _ := first["cases"].([]any)
	if len(items) != reportQueueLimit || next == "" {
		t.Fatal("native case queue did not return a bounded first page")
	}
	raw, _ := json.Marshal(map[string]string{"after": next})
	last := post(list, fixture.operator.token, "", string(raw), http.StatusOK)
	lastItems, _ := last["cases"].([]any)
	if len(lastItems) == 0 || len(lastItems) > reportQueueLimit {
		t.Fatal("native case queue continuation did not return an eligible page")
	}
	seen := make(map[any]bool)
	for _, item := range append(items, lastItems...) {
		row, ok := item.(map[string]any)
		if !ok || seen[row["caseId"]] || row["body"] != nil || row["target"] != nil {
			t.Fatal("case queue duplicated metadata or exposed evidence")
		}
		seen[row["caseId"]] = true
	}
	post(list, fixture.second.token, "", string(raw), http.StatusBadRequest)
	tampered, _ := json.Marshal(map[string]string{"after": next + "A"})
	post(list, fixture.operator.token, "", string(tampered), http.StatusBadRequest)
	t.Log("Operator base-key queue kept a bounded keyset page and rejected a cross-operator or altered cursor")
}

func verifyFormalReportResolutionRace(t *testing.T, ctx context.Context, client *http.Client, address, rawCase string, tokens ...string) {
	t.Helper()
	if _, err := message.ParseID(rawCase); err != nil || len(tokens) != 2 || tokens[0] == tokens[1] {
		t.Fatal("the race requires an exact case and two independent operator identities")
	}
	type result struct{ id, status int }
	responses, ready, start := make(chan result, 2), make(chan struct{}, 2), make(chan struct{})
	resolve := func(i int, token string) result {
		choice := []report.Disposition{report.PolicyViolation, report.InsufficientEvidence}[i]
		data, _ := json.Marshal(map[string]any{"caseId": rawCase, "expectedRevision": 1, "disposition": choice})
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, "https://"+address+httpapi.WorldReportControlPath+"/resolve", strings.NewReader(string(data)))
		if err != nil {
			return result{id: i}
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer "+token)
		req.Header.Set("Idempotency-Key", "owned-race-revision-1")
		resp, err := client.Do(req)
		if err != nil {
			return result{id: i}
		}
		defer resp.Body.Close()
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		return result{id: i, status: resp.StatusCode}
	}
	for i, token := range tokens {
		go func() {
			ready <- struct{}{}
			<-start
			responses <- resolve(i, token)
		}()
	}
	<-ready
	<-ready
	close(start)
	winner, loser := -1, -1
	for range tokens {
		res := <-responses
		switch res.status {
		case http.StatusOK:
			if winner != -1 {
				t.Fatal("both independent reviewers resolved the same case revision")
			}
			winner = res.id
		case http.StatusConflict, http.StatusServiceUnavailable:
			loser = res.id
		default:
			t.Fatalf("unexpected case-race HTTP result: %d", res.status)
		}
	}
	if winner == -1 || loser == -1 || resolve(winner, tokens[winner]).status != http.StatusOK || resolve(loser, tokens[loser]).status != http.StatusConflict {
		t.Fatal("revision race did not retain exactly one stable terminal receipt")
	}
	t.Log("Two independently authenticated operators raced one case; only one decision committed and the stale command conflicted")
}
