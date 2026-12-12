package dynamo

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/aws/retry"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"

	"github.com/lqepoch/nexvox/internal/app/identity"
	"github.com/lqepoch/nexvox/internal/app/sessionregistry"
	"github.com/lqepoch/nexvox/internal/app/sessionrevocation"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
)

type generationHTTPFunc func(*http.Request) (*http.Response, error)

func (f generationHTTPFunc) Do(r *http.Request) (*http.Response, error) { return f(r) }

func TestProtectedGenerationSDKDoesNotResubmitRetryableWrite(t *testing.T) {
	for _, tc := range []struct {
		name  string
		newer bool
	}{
		{"unchanged state stays unconfirmed", false},
		{"newer state is observed, not attributed", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
			defer cancel()
			tenant, _ := channel.ParseTenantID("owned-tenant")
			account, _ := identity.ParseUserID("owned-account")
			character, _ := message.ParseID("owned-character")
			world, _ := channel.ParseWorldID("owned-world")
			actor := identity.ProtectedActor{Tenant: tenant, Account: account, Character: character, World: world, Generation: 4, Revision: 7}
			principal, _ := sessionregistry.NewPrincipal(tenant, account.String())
			key := protectedBindingKey(tenant, account)
			table := "protected-test-only"
			reads, writes := 0, 0
			var operations []string
			// Exercise SDK serialization and retry middleware without any network transport.
			// 验证 SDK 序列化和重试中间件，不使用任何网络传输。
			reply := func(status int, body string) (*http.Response, error) {
				return &http.Response{StatusCode: status, Header: http.Header{"Content-Type": []string{"application/x-amz-json-1.0"}}, Body: io.NopCloser(strings.NewReader(body))}, nil
			}
			retryable := `{"__type":"com.amazonaws.dynamodb.v20120810#InternalServerError","message":"synthetic retryable response"}`
			wire := generationHTTPFunc(func(req *http.Request) (*http.Response, error) {
				defer req.Body.Close()
				if req.Method != http.MethodPost || req.URL.Scheme != "https" || req.URL.Host != "protected-generation.invalid" ||
					(req.URL.Path != "/" && req.URL.Path != "") || req.Header.Get("Authorization") == "" {
					t.Fatal("unexpected request to the no-dial fixture")
				}
				var in struct {
					TableName      string
					Key            map[string]map[string]string
					ConsistentRead bool
					TransactItems  []struct {
						Update *struct {
							TableName                             string
							Key                                   map[string]map[string]string
							ConditionExpression, UpdateExpression string
							ExpressionAttributeValues             map[string]map[string]any
						}
					}
				}
				if err := json.NewDecoder(io.LimitReader(req.Body, 16<<10)).Decode(&in); err != nil {
					t.Fatal("could not decode SDK request")
				}
				matchKey := func(k map[string]map[string]string) bool {
					return len(k) == 2 && k["pk"]["S"] == protectedText(key["pk"]) && k["sk"]["S"] == protectedText(key["sk"])
				}
				switch req.Header.Get("X-Amz-Target") {
				case "DynamoDB_20120810.GetItem":
					reads++
					operations = append(operations, "read")
					if in.TableName != table || !matchKey(in.Key) || !in.ConsistentRead {
						t.Fatal("observation was not an exact strong read")
					}
					if reads == 1 {
						return reply(http.StatusServiceUnavailable, retryable)
					}
					g, r := "4", "7"
					if writes > 0 && tc.newer {
						g, r = "5", "8"
					}
					item := map[string]map[string]any{
						"pk": {"S": protectedText(key["pk"])}, "sk": {"S": protectedText(key["sk"])},
						"schema": {"S": bindingSchema}, "tenant": {"S": tenant.String()}, "account": {"S": account.String()},
						"character": {"S": character.String()}, "world": {"S": world.String()}, "generation": {"N": g}, "binding_revision": {"N": r},
						"active": {"BOOL": true}, "valid_ns": {"N": strconv.FormatInt(time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC).UnixNano(), 10)},
					}
					body, err := json.Marshal(map[string]any{"Item": item})
					if err != nil {
						t.Fatal("could not encode binding fixture")
					}
					return reply(http.StatusOK, string(body))
				case "DynamoDB_20120810.TransactWriteItems":
					writes++
					operations = append(operations, "write")
					if len(in.TransactItems) != 1 || in.TransactItems[0].Update == nil {
						t.Fatal("expected exactly one CAS update")
					}
					u := in.TransactItems[0].Update
					v := u.ExpressionAttributeValues
					if u.TableName != table || !matchKey(u.Key) || u.UpdateExpression != "SET #g = :ng, #r = :nr" ||
						!strings.Contains(u.ConditionExpression, "#g = :g AND #r = :r") || v[":g"]["N"] != "4" || v[":r"]["N"] != "7" ||
						v[":ng"]["N"] != "5" || v[":nr"]["N"] != "8" || v[":b"]["BOOL"] != true {
						t.Fatal("unexpected serialized CAS")
					}
					// A 503 does not establish whether this operation changed state.
					// 503 不证明此操作是否改变了状态。
					return reply(http.StatusServiceUnavailable, retryable)
				default:
					t.Fatal("unexpected SDK operation")
					return nil, errors.New("unexpected SDK operation")
				}
			})
			client := dynamodb.New(dynamodb.Options{
				Region: "us-east-1", BaseEndpoint: aws.String("https://protected-generation.invalid"), HTTPClient: wire,
				Credentials: credentials.NewStaticCredentialsProvider("synthetic-test-key", "synthetic-test-secret", ""),
				Retryer:     retry.AddWithMaxBackoffDelay(retry.NewStandard(), time.Millisecond),
			})
			writer, err := NewProtectedGeneration(table, client, actor)
			if err != nil {
				t.Fatal(err)
			}
			if gen, err := writer.CurrentGeneration(ctx, principal); err != nil || gen != 4 || reads != 2 || writes != 0 {
				t.Fatal("standard SDK read did not retry the local 503 exactly once")
			}
			operations = nil
			owner, err := sessionrevocation.New(writer, sessionrevocation.Config{AuthorityTimeout: time.Second, ReconcileTimeout: time.Second,
				Registry: sessionregistry.Config{GlobalLimit: 1, PerUserLimit: 1, ConcurrentNotify: 1, Timeout: time.Second, RetryDelay: time.Second, Now: time.Now}})
			if err != nil {
				t.Fatal(err)
			}
			got, err := owner.Revoke(ctx, principal, actor.Generation)
			wantOrder := "read read write read"
			if tc.newer {
				// Separate local reconciliation observes the newer fence.
				// 独立的本地协调观察到较新的栅栏。
				wantOrder += " read"
				if err != nil || got.Generation != 5 || got.Evidence != sessionrevocation.ObservedNewer {
					t.Fatal("ambiguous write was incorrectly attributed")
				}
			} else if !errors.Is(err, sessionrevocation.ErrUnconfirmed) || got.Evidence != sessionrevocation.NoEvidence {
				t.Fatal("unchanged state did not preserve ambiguity")
			}
			if writes != 1 || strings.Join(operations, " ") != wantOrder {
				t.Fatal("mutation was resubmitted or observation order changed")
			}
		})
	}
}
