package dynamo

import "github.com/aws/aws-sdk-go-v2/service/dynamodb"

// RuntimeTables contains the independent authority and message capabilities, not the raw provider.
// RuntimeTables 包含独立的会话权威和消息能力，不暴露底层提供方。
type RuntimeTables struct {
	Authority *SessionAuthority
	Messages  *Repository
}

// NewRuntimeTables binds an already scoped SDK client without probing it or choosing credentials.
// NewRuntimeTables 绑定已限定作用域的 SDK 客户端，不探测服务或选择凭证。
func NewRuntimeTables(client *dynamodb.Client, authorityTable, messageTable string) (RuntimeTables, error) {
	if client == nil || authorityTable == messageTable {
		return RuntimeTables{}, ErrInvalid
	}
	authority, err := NewSessionAuthority(authorityTable, client)
	if err != nil {
		return RuntimeTables{}, err
	}
	messages, err := NewRepository(client, messageTable)
	if err != nil {
		return RuntimeTables{}, err
	}
	return RuntimeTables{Authority: authority, Messages: messages}, nil
}
