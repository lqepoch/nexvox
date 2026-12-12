package awsconfig

import (
	"context"
	"errors"
	"net/http"
	"os"
	"os/exec"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"

	"github.com/lqepoch/nexvox/internal/app/identity"
	"github.com/lqepoch/nexvox/internal/platform/preflight"
)

func TestOfficialDirectoryConstructionLoadsOnceWithNoIO(t *testing.T) {
	const child = "NEXVOX_SYNTHETIC_DIRECTORY_TEST"
	if os.Getenv(child) == "" {
		ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
		defer cancel()
		cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestOfficialDirectoryConstructionLoadsOnceWithNoIO$")
		cmd.Env = []string{child + "=1", "HOME=" + t.TempDir(), "AWS_REGION=us-west-2", "AWS_ENDPOINT_URL_DYNAMODB=https://invalid.example.invalid", "AWS_ENABLE_ENDPOINT_DISCOVERY=true"}
		if output, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("isolated loader failed: %v: %s", err, output)
		}
		return
	}
	c, a, workload := dynamoFixture(t)
	target := preflight.DynamoDirectoryTarget{
		Dynamo: workload, Issuer: c.Issuers[0].Cognito.Issuer, Tenant: c.Issuers[0].Tenant, DirectoryTable: "SyntheticDirectory", Timeout: time.Second,
	}
	seal, err := preflight.ApproveDynamoDirectoryTarget(c, a, target, target)
	if err != nil {
		t.Fatal(err)
	}
	var loadCalls, dialCalls atomic.Int32
	noDial := &http.Client{Transport: testRoundTripper(func(*http.Request) (*http.Response, error) { dialCalls.Add(1); return nil, ErrConfiguration })}
	load := func(ctx context.Context, opts ...func(*config.LoadOptions) error) (aws.Config, error) {
		loadCalls.Add(1)
		return config.LoadDefaultConfig(ctx, append(opts, config.WithHTTPClient(noDial))...)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	got, err := newDynamoDirectory(ctx, seal, load)
	caps := got.Adapters()
	directory, b, ok := got.Identity()
	if err != nil || caps.Authority == nil || caps.Messages == nil || directory == nil || !ok || b.Tenant != target.Tenant || b.Cognito.Issuer != target.Issuer {
		t.Fatalf("missing exact scoped capabilities: %v", err)
	}
	if value, err := directory.ResolveBinding(ctx, identity.IssuerSubject{Issuer: "https://different.example.invalid", Subject: "synthetic"}); value != (identity.Binding{}) || !errors.Is(err, identity.ErrNoBinding) {
		t.Fatal("different issuer did not deny before provider")
	}
	b.Cognito.RequiredScopes[0] = "disconnected-copy"
	if _, fresh, _ := got.Identity(); fresh.Cognito.RequiredScopes[0] != "chat/read" {
		t.Fatal("directory policy exposed mutable state")
	}
	if loadCalls.Load() != 1 || dialCalls.Load() != 0 {
		t.Fatal("loader did not run exactly once with zero provider I/O")
	}
}

func TestDirectoryDriftOrCanceledBeforeLoad(t *testing.T) {
	c, a, p := dynamoFixture(t)
	target := preflight.DynamoDirectoryTarget{
		Dynamo: p, Issuer: c.Issuers[0].Cognito.Issuer, Tenant: c.Issuers[0].Tenant, DirectoryTable: "SyntheticDirectory", Timeout: time.Second,
	}
	drift := target
	drift.DirectoryTable = "OtherDirectory"
	refused, err := preflight.ApproveDynamoDirectoryTarget(c, a, drift, target)
	if !errors.Is(err, preflight.ErrDynamoTarget) {
		t.Fatal("directory drift unexpectedly approved")
	}
	correct, err := preflight.ApproveDynamoDirectoryTarget(c, a, target, target)
	if err != nil {
		t.Fatal(err)
	}
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	never := func(context.Context, ...func(*config.LoadOptions) error) (aws.Config, error) {
		t.Fatal("rejected capability reached loader")
		return aws.Config{}, nil
	}
	for _, tc := range []struct {
		ctx  context.Context
		seal preflight.ApprovedDynamoDirectoryTarget
	}{
		{t.Context(), refused}, {t.Context(), preflight.ApprovedDynamoDirectoryTarget{}}, {canceled, correct},
	} {
		got, err := newDynamoDirectory(tc.ctx, tc.seal, never)
		if directory, _, ok := got.Identity(); directory != nil || ok || got.Adapters() != (Dynamo{}) || !errors.Is(err, ErrConfiguration) {
			t.Fatal("rejected capability exposed adapters")
		}
	}
}
