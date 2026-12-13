package dynamo

import (
	"fmt"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
)

// PrivateInboxIndex is a keys-only candidate index, not an authorization or message-data index.
// PrivateInboxIndex 只索引候选键，不作为授权或消息正文索引。
const PrivateInboxIndex = "private-inbox-by-activity-v1"

const (
	inboxIndexPK = "private_inbox_viewer"
	inboxIndexSK = "private_inbox_order"
	inboxSchema  = "nexvox-private-inbox-view-v1"
)

type inboxProjection struct {
	viewer, peer   channel.PrivateParticipant
	viewerInc      message.ID
	peerInc        message.ID
	locator        message.ID
	ordinal        uint64
	blocks         [2]uint64
	acceptedAt     time.Time
	lastIncoming   uint64
	incomingBlocks [2]uint64
}

func inboxViewerKey(viewer channel.PrivateParticipant, incarnation message.ID) string {
	return "private-inbox#" + hash(viewer.Tenant().String(), viewer.Account(), incarnation.String())
}

func inboxOrderKey(at time.Time, locator message.ID) string {
	return fmt.Sprintf("%020d#%s", at.UnixNano(), locator.String())
}

func (p inboxProjection) key() map[string]types.AttributeValue {
	return map[string]types.AttributeValue{"pk": str(inboxViewerKey(p.viewer, p.viewerInc)), "sk": str("CONVERSATION#" + p.locator.String())}
}

func (p inboxProjection) valid() bool {
	_, err := channel.NewPrivatePair(p.viewer, p.peer)
	return err == nil && p.locator.String() != "" && p.viewerInc.String() != "" && p.peerInc.String() != "" &&
		p.ordinal > 0 && p.acceptedAt.UnixNano() > 0 && p.lastIncoming <= p.ordinal
}

// inboxProjectionWrite only keeps candidate pointers and a visibility-scoped incoming watermark.
// inboxProjectionWrite 只保留候选位置和受可见性世代约束的入站水位。
func inboxProjectionWrite(table string, p inboxProjection, incoming bool) types.TransactWriteItem {
	key := p.key()
	names := map[string]string{
		"#schema": "schema", "#tenant": "tenant", "#viewer": "viewer", "#peer": "peer", "#vinc": "viewer_incarnation",
		"#pinc": "peer_incarnation", "#id": "locator", "#ord": "ordinal", "#at": "accepted_at", "#b1": "first_block_revision",
		"#b2": "second_block_revision", "#gp": inboxIndexPK, "#gs": inboxIndexSK,
	}
	values := map[string]types.AttributeValue{
		":schema": str(inboxSchema), ":tenant": str(p.viewer.Tenant().String()), ":viewer": str(p.viewer.Account()),
		":peer": str(p.peer.Account()), ":vinc": str(p.viewerInc.String()), ":pinc": str(p.peerInc.String()), ":id": str(p.locator.String()),
		":ord": protectedUint(p.ordinal), ":at": str(p.acceptedAt.UTC().Format(time.RFC3339Nano)),
		":b1": protectedUint(p.blocks[0]), ":b2": protectedUint(p.blocks[1]),
		":gp": key["pk"], ":gs": str(inboxOrderKey(p.acceptedAt, p.locator)),
	}
	update := "SET #schema=:schema,#tenant=:tenant,#viewer=:viewer,#peer=:peer,#vinc=:vinc,#pinc=:pinc,#id=:id,#ord=:ord,#at=:at,#b1=:b1,#b2=:b2,#gp=:gp,#gs=:gs"
	if incoming {
		names["#incoming"], names["#i1"], names["#i2"] = "latest_incoming", "incoming_first_block_revision", "incoming_second_block_revision"
		update += ",#incoming=:ord,#i1=:b1,#i2=:b2"
	}
	return types.TransactWriteItem{Update: &types.Update{
		TableName: &table, Key: key, UpdateExpression: aws.String(update),
		ConditionExpression:      aws.String("attribute_not_exists(pk) OR (#schema=:schema AND #tenant=:tenant AND #viewer=:viewer AND #peer=:peer AND #vinc=:vinc AND #pinc=:pinc AND #id=:id AND #ord<:ord)"),
		ExpressionAttributeNames: names, ExpressionAttributeValues: values,
	}}
}

func decodeInboxProjection(viewer channel.PrivateParticipant, incarnation, locator message.ID, row map[string]types.AttributeValue) (inboxProjection, bool) {
	peer, pErr := channel.NewPrivateParticipant(viewer.Tenant(), getString(row, "peer"))
	peerInc, iErr := message.ParseID(getString(row, "peer_incarnation"))
	at, aErr := time.Parse(time.RFC3339Nano, getString(row, "accepted_at"))
	p := inboxProjection{viewer: viewer, viewerInc: incarnation, peer: peer, peerInc: peerInc, locator: locator,
		ordinal: protectedReadUint(row["ordinal"]), acceptedAt: at,
		blocks:         [2]uint64{protectedReadUint(row["first_block_revision"]), protectedReadUint(row["second_block_revision"])},
		lastIncoming:   protectedReadUint(row["latest_incoming"]),
		incomingBlocks: [2]uint64{protectedReadUint(row["incoming_first_block_revision"]), protectedReadUint(row["incoming_second_block_revision"])},
	}
	baseLength := 15
	if row["latest_incoming"] != nil || row["incoming_first_block_revision"] != nil || row["incoming_second_block_revision"] != nil {
		if p.lastIncoming == 0 || !exactInboxNumber(row["latest_incoming"], p.lastIncoming) ||
			!exactInboxNumber(row["incoming_first_block_revision"], p.incomingBlocks[0]) ||
			!exactInboxNumber(row["incoming_second_block_revision"], p.incomingBlocks[1]) {
			return inboxProjection{}, false
		}
		baseLength += 3
	}
	if pErr != nil || iErr != nil || aErr != nil || len(row) != baseLength || !p.valid() || !protectedExactKey(row, p.key()) ||
		!exactInboxNumber(row["first_block_revision"], p.blocks[0]) || !exactInboxNumber(row["second_block_revision"], p.blocks[1]) ||
		getString(row, "accepted_at") != at.UTC().Format(time.RFC3339Nano) ||
		getString(row, "schema") != inboxSchema || getString(row, "tenant") != viewer.Tenant().String() ||
		getString(row, "viewer") != viewer.Account() || getString(row, "viewer_incarnation") != incarnation.String() ||
		getString(row, "locator") != locator.String() || getString(row, inboxIndexPK) != inboxViewerKey(viewer, incarnation) ||
		getString(row, inboxIndexSK) != inboxOrderKey(at, locator) {
		return inboxProjection{}, false
	}
	return p, true
}

func (p inboxProjection) unread(marker uint64) bool {
	return p.incomingBlocks == p.blocks && p.lastIncoming > marker
}

func exactInboxNumber(value types.AttributeValue, expected uint64) bool {
	n, ok := value.(*types.AttributeValueMemberN)
	return ok && n != nil && n.Value == fmt.Sprint(expected)
}
