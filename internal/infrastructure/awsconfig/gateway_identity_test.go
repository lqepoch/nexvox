package awsconfig

import (
	"testing"

	"github.com/lqepoch/nexvox/internal/platform/preflight"
)

func TestGatewayIdentityRequiresApprovedEC2Caller(t *testing.T) {
	target := preflight.DynamoGatewayTarget{Partition: "aws", Account: "123456789012", Role: "FixtureRole"}
	prefix := "arn:aws:sts::123456789012:assumed-role/FixtureRole/"
	for _, tc := range []struct {
		account, arn string
		allowed      bool
	}{
		{target.Account, prefix + "i-1234567890abcdef0", true},
		{target.Account, prefix + "unproven-session", false},
		{target.Account, prefix + "i-12345678/extra", false},
		{"987654321098", prefix + "i-12345678", false},
		{target.Account, "arn:aws:sts::123456789012:assumed-role/OtherRole/i-12345678", false},
	} {
		if got := matchesGatewayWorkload(target, tc.account, tc.arn); got != tc.allowed {
			t.Errorf("principal authorization=%v, expected %v", got, tc.allowed)
		}
	}
	if err := VerifyGatewayWorkload(t.Context(), preflight.ApprovedDynamoGatewayTarget{}); err == nil {
		t.Fatal("zero approval attempted workload identity")
	}
}
