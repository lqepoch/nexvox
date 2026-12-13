package dynamo

import "github.com/aws/aws-sdk-go-v2/service/dynamodb"

// GatewayTables owns session issuance, the identity directory and subscription reads, never message or stream storage.
// GatewayTables 管理会话签发、身份目录和订阅读取，不持有消息或流存储。
type GatewayTables struct {
	Authority     *SessionAuthority
	Directory     *CognitoBindingResolver
	Subscriptions *ProtectedWorldSubscription
}

// NewGatewayTables uses an already scoped client to bind distinct authority and directory tables.
// NewGatewayTables 使用已限定作用域的客户端绑定独立权威表和目录表。
func NewGatewayTables(client *dynamodb.Client, authorityTable string, cfg CognitoBindingConfig) (GatewayTables, error) {
	if client == nil || authorityTable == cfg.Table {
		return GatewayTables{}, ErrInvalid
	}
	authority, err := NewSessionAuthority(authorityTable, client)
	if err != nil {
		return GatewayTables{}, err
	}
	directory, err := NewCognitoBindingResolver(cfg, client)
	if err != nil {
		return GatewayTables{}, err
	}
	subscriptions, err := NewProtectedWorldSubscription(authorityTable, client)
	if err != nil {
		return GatewayTables{}, err
	}
	return GatewayTables{Authority: authority, Directory: directory, Subscriptions: subscriptions}, nil
}
