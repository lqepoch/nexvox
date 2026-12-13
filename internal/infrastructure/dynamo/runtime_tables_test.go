package dynamo

import (
	"testing"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
)

func TestRuntimeTablesKeepScopedClientAndSeparateTables(t *testing.T) {
	client := &dynamodb.Client{}
	adapters, err := NewRuntimeTables(client, "AuthorityTable", "MessageTable")
	if err != nil || adapters.Authority == nil || adapters.Messages == nil {
		t.Fatalf("construct independent runtime adapters: %v", err)
	}
	if adapters.Authority.authorityTable != "AuthorityTable" || adapters.Authority.client != client ||
		adapters.Messages.table != "MessageTable" || adapters.Messages.client != client ||
		adapters.Messages.layout != OutboxLayoutV1 {
		t.Fatal("runtime adapters did not retain their scoped client, table or existing layout")
	}
}

func TestRuntimeTablesRejectIncompleteOrAliasedBindings(t *testing.T) {
	client := &dynamodb.Client{}
	for _, tc := range []struct {
		name, authority, messages string
		client                    *dynamodb.Client
	}{
		{"missing client", "AuthorityTable", "MessageTable", nil},
		{"aliased table", "SharedTable", "SharedTable", client},
		{"invalid authority", "", "MessageTable", client},
		{"invalid message", "AuthorityTable", "", client},
	} {
		t.Run(tc.name, func(t *testing.T) {
			adapter, err := NewRuntimeTables(tc.client, tc.authority, tc.messages)
			if err == nil || adapter != (RuntimeTables{}) {
				t.Fatal("invalid binding exposed a partial adapter")
			}
		})
	}
}
