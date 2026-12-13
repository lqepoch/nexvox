package dynamo

import (
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/lqepoch/nexvox/internal/domain/channel"
)

func TestProtectedEventDefinitionUsesAuthoritativeDeadlineAndExactSchema(t *testing.T) {
	route, _ := channel.ParseWorldRoutingKey(channel.KindEvent, "tenant", "world", "id")
	key := protectedGroupDefinitionKey(route)
	row := protectedGroupDefinitionKey(route)
	start := time.Date(2026, 12, 13, 12, 0, 0, 0, time.UTC)
	end := start.Add(time.Hour)
	row["schema"], row["tenant"], row["world"], row["channel"] = str(protectedEventDefinitionSchema), str("tenant"), str("world"), str("id")
	row["active"], row["revision"], row["kind"] = &types.AttributeValueMemberBOOL{Value: true}, protectedUint(1), protectedUint(uint64(channel.KindEvent))
	row["starts_ns"], row["ends_ns"] = protectedInt(start.UnixNano()), protectedInt(end.UnixNano())
	definition, ok := decodeProtectedGroupDefinition(route, key, row)
	if !ok || !definition.ActiveAt(start) || definition.ActiveAt(end) {
		t.Fatal("stored event did not enforce its exact schedule")
	}
	row["schema"] = str(protectedGroupDefinitionSchema)
	if _, ok := decodeProtectedGroupDefinition(route, key, row); ok {
		t.Fatal("legacy group row was treated as timed authority")
	}
	row["schema"] = str(protectedEventDefinitionSchema)
	row["ends_ns"] = &types.AttributeValueMemberN{Value: "+2040"}
	if _, ok := decodeProtectedGroupDefinition(route, key, row); ok {
		t.Fatal("noncanonical deadline was accepted")
	}
}
