package preflight

import (
	"errors"
	"regexp"
	"strings"
)

// ErrDynamoTarget means the explicit DynamoDB target or standalone role contract was not approved.
// ErrDynamoTarget 表示明确的 DynamoDB 目标或独立角色约定未获批准。
var ErrDynamoTarget = errors.New("unapproved DynamoDB workload target")

// DynamoTarget describes the reviewed contract, not the current caller's verified AWS identity.
// DynamoTarget 描述获准的契约，不代表已经验证当前调用者的 AWS 身份。
type DynamoTarget struct {
	Partition, Region, Account, Role string
	AuthorityTable, MessageTable     string
}

// ApprovedDynamoTarget is produced only after validating the independent deployment approval.
// ApprovedDynamoTarget 仅在验证独立部署批准后生成。
type ApprovedDynamoTarget struct{ target DynamoTarget }

// Value returns the exact approved values; the zero representation is invalid.
// Value 返回确切的批准值；零值无效。
func (t ApprovedDynamoTarget) Value() (DynamoTarget, bool) { return t.target, t.target.Account != "" }

var (
	commercialRegion = regexp.MustCompile(`^[a-z]{2}-[a-z0-9]+-[1-9][0-9]?$`)
	awsAccount       = regexp.MustCompile(`^[0-9]{12}$`)
	awsRole          = regexp.MustCompile(`^[a-zA-Z0-9_+=,.@-]{1,64}$`)
	dynamoTable      = regexp.MustCompile(`^[a-zA-Z0-9_.-]{3,255}$`)
)

// ApproveDynamoTarget supports a commercial standalone EC2 instance role and two literal tables only.
// ApproveDynamoTarget 仅支持商业分区独立 EC2 实例角色及两张字面表名。
func ApproveDynamoTarget(c Config, a Approval, proposed, approved DynamoTarget) (ApprovedDynamoTarget, error) {
	if err := Validate(c, a); err != nil {
		return ApprovedDynamoTarget{}, err
	}
	if proposed != approved || !validDynamoWorkload(c, proposed.Partition, proposed.Region, proposed.Account, proposed.Role) ||
		!dynamoTable.MatchString(proposed.AuthorityTable) || !dynamoTable.MatchString(proposed.MessageTable) ||
		proposed.AuthorityTable == proposed.MessageTable {
		return ApprovedDynamoTarget{}, ErrDynamoTarget
	}
	return ApprovedDynamoTarget{target: proposed}, nil
}

func validDynamoWorkload(c Config, partition, region, account, role string) bool {
	return c.Deployment.Profile == Standalone && partition == "aws" && region == c.Deployment.Region &&
		commercialRegion.MatchString(region) && !strings.HasPrefix(region, "cn-") &&
		awsAccount.MatchString(account) && awsRole.MatchString(role)
}
