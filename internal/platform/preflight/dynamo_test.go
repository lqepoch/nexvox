package preflight

import (
	"errors"
	"testing"
)

func TestApproveDynamoTarget(t *testing.T) {
	valid := DynamoTarget{"aws", "us-east-1", "123456789012", "SyntheticRole", "SyntheticAuthority", "SyntheticMessages"}
	for _, tc := range []struct {
		name   string
		change func(*Config, *Approval, *DynamoTarget, *DynamoTarget)
		want   error
	}{
		{"approved", func(*Config, *Approval, *DynamoTarget, *DynamoTarget) {}, nil},
		{"no independent approval", func(_ *Config, _ *Approval, _ *DynamoTarget, a *DynamoTarget) { *a = DynamoTarget{} }, ErrDynamoTarget},
		{"different account", func(_ *Config, _ *Approval, _ *DynamoTarget, a *DynamoTarget) { a.Account = "000000000000" }, ErrDynamoTarget},
		{"different role", func(_ *Config, _ *Approval, _ *DynamoTarget, a *DynamoTarget) { a.Role = "DifferentRole" }, ErrDynamoTarget},
		{"cannot swap tables", func(_ *Config, _ *Approval, _ *DynamoTarget, a *DynamoTarget) {
			a.AuthorityTable, a.MessageTable = a.MessageTable, a.AuthorityTable
		}, ErrDynamoTarget},
		{"cannot share table", func(_ *Config, _ *Approval, p, a *DynamoTarget) { p.AuthorityTable = p.MessageTable; *a = *p }, ErrDynamoTarget},
		{"no ARN table", func(_ *Config, _ *Approval, p, a *DynamoTarget) {
			p.AuthorityTable = "arn:aws:dynamodb:us-east-1:123456789012:table/X"
			*a = *p
		}, ErrDynamoTarget},
		{"not managed", func(c *Config, a *Approval, _ *DynamoTarget, _ *DynamoTarget) {
			c.Deployment.Profile = GameLift
			c.Deployment.GameLiftTopology = ManagedEC2Adjunct
			a.Deployment = c.Deployment
		}, ErrDynamoTarget},
		{"China", func(c *Config, a *Approval, p, q *DynamoTarget) {
			p.Region = "cn-north-1"
			c.Deployment.Region = p.Region
			a.Deployment = c.Deployment
			*q = *p
		}, ErrDynamoTarget},
		{"GovCloud", func(c *Config, a *Approval, p, q *DynamoTarget) {
			p.Region = "us-gov-west-1"
			c.Deployment.Region = p.Region
			a.Deployment = c.Deployment
			*q = *p
		}, ErrDynamoTarget},
		{"other region", func(_ *Config, _ *Approval, p, a *DynamoTarget) { p.Region = "us-west-2"; *a = *p }, ErrDynamoTarget},
		{"requires full preflight", func(_ *Config, a *Approval, _ *DynamoTarget, _ *DynamoTarget) { a.ListenerPort = 0 }, ErrListener},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, a := fixture(t)
			p, q := valid, valid
			tc.change(&c, &a, &p, &q)
			token, err := ApproveDynamoTarget(c, a, p, q)
			val, ok := token.Value()
			if !errors.Is(err, tc.want) || ok != (tc.want == nil) || (ok && val != valid) || (!ok && val != (DynamoTarget{})) {
				t.Fatalf("unexpected approval/result: valid=%v, err=%v", ok, err)
			}
		})
	}
}
