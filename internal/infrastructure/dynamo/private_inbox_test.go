package dynamo

import (
	"bytes"
	"crypto/aes"
	"crypto/cipher"
	"encoding/base64"
	"errors"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/lqepoch/nexvox/internal/domain/message"
	"github.com/lqepoch/nexvox/internal/service/privatemessage"
)

func TestPrivateInboxCursorCannotMoveAcrossSessionsOrExposeTheCandidate(t *testing.T) {
	b, err := aes.NewCipher(bytes.Repeat([]byte{7}, 32))
	if err != nil {
		t.Fatal(err)
	}
	cipher, err := cipher.NewGCMWithRandomNonce(b)
	if err != nil {
		t.Fatal(err)
	}
	clock := time.Now().UTC()
	view := inboxViewer{aad: []byte("first-anchored-session"), until: clock.Add(time.Minute)}
	i := &PrivateInbox{cursor: cipher, since: clock.Add(-time.Minute)}
	state, err := i.openCursor(view, "")
	if err != nil {
		t.Fatal(err)
	}
	hidden, _ := message.ParseID("concealed-candidate")
	after := inboxOrderKey(clock.Add(-time.Second), hidden)
	a, err := i.sealCursor(view, state, after)
	if err != nil {
		t.Fatal(err)
	}
	both, err := i.sealCursor(view, state, after)
	if err != nil || a == both {
		t.Fatal("paging must use a fresh random nonce")
	}
	raw, _ := base64.RawURLEncoding.DecodeString(a)
	if bytes.Contains(raw, []byte(after)) || bytes.Contains(raw, []byte(hidden.String())) {
		t.Fatal("opaque cursor disclosed withheld key material")
	}
	got, err := i.openCursor(view, a)
	if err != nil || got.After != after || got.Deadline != state.Deadline || !got.Through.Equal(state.Through) {
		t.Fatal("the authorized viewer could not continue its exact observation window")
	}
	if _, err := i.openCursor(inboxViewer{aad: []byte("other-session"), until: view.until}, a); !errors.Is(err, privatemessage.ErrDenied) {
		t.Fatal("cursor could be reused with a different anchored session")
	}
	raw[len(raw)/2] ^= 1
	if _, err := i.openCursor(view, base64.RawURLEncoding.EncodeToString(raw)); !errors.Is(err, privatemessage.ErrDenied) {
		t.Fatal("tampered cursor was not concealed")
	}
	state.Deadline = clock.Add(-time.Second).UnixMilli()
	if _, err := i.sealCursor(view, state, after); !errors.Is(err, privatemessage.ErrDenied) {
		t.Fatal("expired paging state produced a cursor")
	}
}

func TestPrivateInboxRequiresActiveKeysOnlyTypedIndex(t *testing.T) {
	keys := func(h, s string) []types.KeySchemaElement {
		return []types.KeySchemaElement{{AttributeName: &h, KeyType: types.KeyTypeHash}, {AttributeName: &s, KeyType: types.KeyTypeRange}}
	}
	table := &types.TableDescription{
		TableName: aws.String("owned-private-table"), TableStatus: types.TableStatusActive, KeySchema: keys("pk", "sk"),
		GlobalSecondaryIndexes: []types.GlobalSecondaryIndexDescription{{
			IndexName: aws.String(PrivateInboxIndex), IndexStatus: types.IndexStatusActive, KeySchema: keys(inboxIndexPK, inboxIndexSK),
			Projection: &types.Projection{ProjectionType: types.ProjectionTypeKeysOnly},
		}},
	}
	for _, name := range []string{"pk", "sk", inboxIndexPK, inboxIndexSK} {
		table.AttributeDefinitions = append(table.AttributeDefinitions, types.AttributeDefinition{AttributeName: aws.String(name), AttributeType: types.ScalarAttributeTypeS})
	}
	if !validPrivateInboxTable("owned-private-table", table) {
		t.Fatal("expected compact candidate index to be accepted")
	}
	index := &table.GlobalSecondaryIndexes[0]
	index.Projection.ProjectionType = types.ProjectionTypeAll
	if validPrivateInboxTable("owned-private-table", table) {
		t.Fatal("index that copies row data was accepted")
	}
	index.Projection.ProjectionType = types.ProjectionTypeKeysOnly
	index.IndexStatus = types.IndexStatusCreating
	if validPrivateInboxTable("owned-private-table", table) {
		t.Fatal("index was admitted before it was active")
	}
	index.IndexStatus = types.IndexStatusActive
	table.AttributeDefinitions[3].AttributeType = types.ScalarAttributeTypeN
	if validPrivateInboxTable("owned-private-table", table) {
		t.Fatal("index admitted with a nonstring order key")
	}
}

func TestInboxPreviewDoesNotSplitUTF8(t *testing.T) {
	body := strings.Repeat("a", 254) + "🚀tail"
	got := inboxPreview(body)
	if !utf8.ValidString(got) || len(got) != 254 || !strings.HasPrefix(body, got) {
		t.Fatal("private preview did not stop at the last complete rune")
	}
}
