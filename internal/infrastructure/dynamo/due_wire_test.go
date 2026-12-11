package dynamo

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	smithy "github.com/aws/smithy-go/endpoints"

	"github.com/lqepoch/nexvox/internal/domain/message"
)

type dueWireResolver struct{ endpoint url.URL }

func (r dueWireResolver) ResolveEndpoint(_ context.Context, _ dynamodb.EndpointParameters) (smithy.Endpoint, error) {
	return smithy.Endpoint{URI: r.endpoint}, nil
}

type dueWireTransport struct {
	host string
	base *http.Transport
}

func (w dueWireTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	u := req.URL
	if req.Method != http.MethodPost || u == nil || u.Scheme != "http" || u.Host != w.host ||
		u.User != nil || u.Opaque != "" || (u.Path != "" && u.Path != "/") || (u.RawPath != "" && u.RawPath != "/") || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" ||
		(req.Host != "" && req.Host != w.host) {
		return nil, errors.New("fixture rejected non-loopback DynamoDB request")
	}
	return w.base.RoundTrip(req)
}

type dueWireValue struct {
	S string
	N string
}

type dueWireAction struct {
	TableName                           string
	Item                                map[string]dueWireValue
	Key                                 map[string]dueWireValue
	ConditionExpression                 string
	UpdateExpression                    string
	ExpressionAttributeNames            map[string]string
	ExpressionAttributeValues           map[string]dueWireValue
	ReturnValuesOnConditionCheckFailure string
}

type dueWireRequest struct {
	ClientRequestToken string
	TransactItems      []map[string]dueWireAction
}

func TestScheduledV2AWSWireOnIsolatedLoopback(t *testing.T) {
	route := topicRoute(t, "wire", "world", "shared")
	c := dueConfig{route.Tenant(), 23, 1}
	p, err := newDuePlanner([32]byte{3}, []dueConfig{c})
	if err != nil {
		t.Fatal(err)
	}
	e, err := message.NewEnvelope(testDueID(t, "message"), "synthetic body", time.Unix(100, 0))
	if err != nil {
		t.Fatal(err)
	}
	accept, err := planScheduledV2Append(p, "fixture-table", c, route, "actor", "once", e)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Unix(110, 0)
	f := scheduledRetryFence{route, e.ID(), "owner", 2, 4, now.Add(5 * time.Second)}
	retry, err := planScheduledV2Retry(p, "fixture-table", c, f, now, 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	sameKey, err := planScheduledV2Retry(p, "fixture-table", c, f, now, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}

	type captured struct {
		target, auth, content string
		body                  []byte
		err                   error
	}
	requests := make(chan captured, 4)
	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 64*1024))
		requests <- captured{r.Header.Get("X-Amz-Target"), r.Header.Get("Authorization"), r.Header.Get("Content-Type"), b, err}
		w.Header().Set("Content-Type", "application/x-amz-json-1.0")
		if strings.Contains(string(b), *retry.ClientRequestToken) {
			w.WriteHeader(http.StatusBadRequest)
			_, _ = io.WriteString(w, `{"__type":"com.amazonaws.dynamodb.v20120810#TransactionCanceledException","CancellationReasons":[{"Code":"ConditionalCheckFailed"},{"Code":"None"},{"Code":"None"}]}`)
			return
		}
		_, _ = io.WriteString(w, `{}`)
	}))
	_ = server.Listener.Close()
	server.Listener = ln
	server.Start()
	defer server.Close()
	endpoint, err := url.Parse(server.URL)
	if err != nil {
		t.Fatal(err)
	}
	dialer := net.Dialer{Timeout: time.Second}
	transport := &http.Transport{DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
		if network != "tcp" || addr != ln.Addr().String() {
			return nil, errors.New("fixture rejected unexpected dial")
		}
		return dialer.DialContext(ctx, "tcp4", addr)
	}}
	defer transport.CloseIdleConnections()
	client := dynamodb.New(dynamodb.Options{
		Region: "us-east-1", EndpointResolverV2: dueWireResolver{*endpoint}, Retryer: aws.NopRetryer{},
		Credentials: aws.CredentialsProviderFunc(func(context.Context) (aws.Credentials, error) {
			return aws.Credentials{AccessKeyID: "NEXVOXWIREFIXTURE", SecretAccessKey: "synthetic-loopback-only", Source: "test-static"}, nil
		}),
		HTTPClient: &http.Client{
			Transport: dueWireTransport{ln.Addr().String(), transport}, Timeout: time.Second,
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
	})
	for i, tc := range []struct {
		input *dynamodb.TransactWriteItemsInput
		ops   []string
		keys  [][2]string
	}{
		{accept, []string{"Put", "Put", "Put", "Put"}, [][2]string{
			{"TENANT#wire#MESSAGE#message", "MESSAGE"}, {"TENANT#wire#OUTBOX#message", "OUTBOX"},
			{"TENANT#wire#SEND#" + hash("actor", "once"), "RECEIPT"}, {"TENANT#wire#DUE#23#00", "0000000100000000000#message"},
		}},
		{retry, []string{"Update", "Delete", "Put"}, [][2]string{
			{"TENANT#wire#OUTBOX#message", "OUTBOX"}, {"TENANT#wire#DUE#23#00", "0000000115000000000#message"},
			{"TENANT#wire#DUE#23#00", "0000000112000000000#message"},
		}},
		{sameKey, []string{"Update", "Update"}, [][2]string{
			{"TENANT#wire#OUTBOX#message", "OUTBOX"}, {"TENANT#wire#DUE#23#00", "0000000115000000000#message"},
		}},
	} {
		reply, err := client.TransactWriteItems(t.Context(), tc.input)
		if i == 1 {
			var rejected *types.TransactionCanceledException
			if reply != nil || !errors.As(err, &rejected) || len(rejected.CancellationReasons) != 3 ||
				aws.ToString(rejected.CancellationReasons[0].Code) != "ConditionalCheckFailed" {
				t.Fatal("SDK did not translate synthetic cancellation response")
			}
		} else if err != nil || reply == nil {
			t.Fatalf("SDK did not translate synthetic success at %d: %v", i, err)
		}
		if len(requests) != 1 {
			t.Fatal("expected exactly one loopback request")
		}
		got := <-requests
		if got.err != nil || got.target != "DynamoDB_20120810.TransactWriteItems" ||
			!strings.Contains(got.auth, "Credential=NEXVOXWIREFIXTURE/") || got.content != "application/x-amz-json-1.0" {
			t.Fatal("wire request missing bounded command or synthetic SigV4 credential")
		}
		var wire dueWireRequest
		if json.Unmarshal(got.body, &wire) != nil || wire.ClientRequestToken != *tc.input.ClientRequestToken || len(wire.TransactItems) != len(tc.ops) {
			t.Fatal("transaction wire token or cardinality changed")
		}
		keys := map[[2]string]bool{}
		for j, entry := range wire.TransactItems {
			op := tc.ops[j]
			a, exists := entry[op]
			key := a.Key
			if op == "Put" {
				key = a.Item
			}
			pair := [2]string{key["pk"].S, key["sk"].S}
			if !exists || len(entry) != 1 || a.TableName != "fixture-table" || pair != tc.keys[j] || keys[pair] ||
				(op != "Put" && len(key) != 2) {
				t.Fatal("SDK serialized wrong operation type, overlapping key, or scope")
			}
			keys[pair] = true
			checkDueWireAction(t, a, tc.input.TransactItems[j])
		}
	}
}

func checkDueWireAction(t *testing.T, w dueWireAction, item types.TransactWriteItem) {
	t.Helper()
	want := dueWireAction{}
	scalars := func(in map[string]types.AttributeValue) map[string]dueWireValue {
		if in == nil {
			return nil
		}
		out := make(map[string]dueWireValue, len(in))
		for key, attr := range in {
			switch a := attr.(type) {
			case *types.AttributeValueMemberS:
				out[key] = dueWireValue{S: a.Value}
			case *types.AttributeValueMemberN:
				out[key] = dueWireValue{N: a.Value}
			default:
				t.Fatal("fixture expects only scalar attributes")
			}
		}
		return out
	}
	switch {
	case item.Put != nil:
		a := item.Put
		want = dueWireAction{TableName: aws.ToString(a.TableName), Item: scalars(a.Item), ConditionExpression: aws.ToString(a.ConditionExpression),
			ExpressionAttributeNames: a.ExpressionAttributeNames, ReturnValuesOnConditionCheckFailure: string(a.ReturnValuesOnConditionCheckFailure)}
	case item.Update != nil:
		a := item.Update
		want = dueWireAction{TableName: aws.ToString(a.TableName), Key: scalars(a.Key), ConditionExpression: aws.ToString(a.ConditionExpression),
			UpdateExpression: aws.ToString(a.UpdateExpression), ExpressionAttributeNames: a.ExpressionAttributeNames,
			ExpressionAttributeValues: scalars(a.ExpressionAttributeValues), ReturnValuesOnConditionCheckFailure: string(a.ReturnValuesOnConditionCheckFailure)}
	case item.Delete != nil:
		a := item.Delete
		want = dueWireAction{TableName: aws.ToString(a.TableName), Key: scalars(a.Key), ConditionExpression: aws.ToString(a.ConditionExpression),
			ExpressionAttributeNames: a.ExpressionAttributeNames, ExpressionAttributeValues: scalars(a.ExpressionAttributeValues),
			ReturnValuesOnConditionCheckFailure: string(a.ReturnValuesOnConditionCheckFailure)}
	default:
		t.Fatal("unexpected planned action")
	}
	if w.ConditionExpression == "" || !reflect.DeepEqual(w, want) {
		t.Fatal("conditional expressions, metadata or request flags changed on the wire")
	}
}
