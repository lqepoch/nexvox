package devhost

import "crypto/sha256"

// validateFixtureRoles keeps independent device-local authority credentials and principal IDs
// distinct, without storing raw bearers or treating a shared character binding as a role.
// validateFixtureRoles 确保设备本地的独立权限凭证和主体标识互不重复，
// 不保存原始凭证，也不把共享的角色绑定当成权限角色。
func validateFixtureRoles(doc fixtureJSON) error {
	bearers := make(map[[sha256.Size]byte]struct{}, 12)
	principals := make(map[string]struct{}, 12)
	add := func(bearer, principal string) bool {
		digest, valid := localCredentialDigest(bearer)
		if !valid || principal == "" {
			return false
		}
		if _, exists := bearers[digest]; exists {
			return false
		}
		if _, exists := principals[principal]; exists {
			return false
		}
		bearers[digest] = struct{}{}
		principals[principal] = struct{}{}
		return true
	}
	if !add(doc.Bearer, doc.Actor) ||
		doc.Trade != nil && !add(doc.Trade.ManagerBearer, doc.Trade.ManagerActor) ||
		doc.Alliance != nil && !add(doc.Alliance.WriterBearer, doc.Alliance.ServerID) ||
		doc.Guild != nil && !add(doc.Guild.WriterBearer, doc.Guild.ServerID) ||
		doc.OwnBlocks != nil && !add(doc.OwnBlocks.PeerBearer, doc.OwnBlocks.PeerID) ||
		doc.WorldMute != nil && !add(doc.WorldMute.OperatorBearer, doc.WorldMute.OperatorActor) ||
		doc.Party != nil && !add(doc.Party.WriterBearer, doc.Party.ServerID) ||
		doc.Raid != nil && !add(doc.Raid.WriterBearer, doc.Raid.ServerID) ||
		doc.Map != nil && !add(doc.Map.WriterBearer, doc.Map.ServerID) ||
		doc.Proximity != nil && !add(doc.Proximity.WriterBearer, doc.Proximity.ServerID) ||
		doc.System != nil && !add(doc.System.WriterBearer, doc.System.WriterID) ||
		doc.WorldHistoryViewer != nil && !add(doc.WorldHistoryViewer.Bearer, doc.WorldHistoryViewer.Actor) {
		return errFixture
	}
	return nil
}
