// Package alliance binds the local direct-membership owner to Alliance only.
// alliance 包将本地直接成员关系权威仅绑定到联盟。
package alliance

import "github.com/lqepoch/nexvox/internal/app/internal/groupmembership"

// Operation errors preserve the kind-specific public outcomes.
// 操作错误保留该类型特有的公开结果。
var ErrInvalid, ErrDenied, ErrConflict, ErrUnavailable = groupmembership.Errors[groupmembership.Alliance]()

// GroupID is distinct from route names and the other membership kind.
// GroupID 与路由名称及另一成员关系类型不同。
type GroupID = groupmembership.GroupID[groupmembership.Alliance]

// CharacterID identifies a canonical game character, not its account.
// CharacterID 标识规范游戏角色，不是账户。
type CharacterID = groupmembership.CharacterID

// Writer carries server-authenticated scope, epoch and expiry.
// Writer 携带服务端认证的作用域、代次及有效期。
type Writer = groupmembership.Writer[groupmembership.Alliance]

// Player carries the verified account; the owner supplies its character.
// Player 携带已认证账户；角色由权威方提供。
type Player = groupmembership.Player

// Change states direct membership for one character.
// Change 定义一个角色的直接成员状态。
type Change = groupmembership.Change

// Delta is one exact, replayable membership operation.
// Delta 是一个确切且可重放的成员关系操作。
type Delta = groupmembership.Delta[groupmembership.Alliance]

// Config pins the exact team, trusted writer, account and limits.
// Config 固定确切群组、可信写入方、账户及资源上限。
type Config = groupmembership.Config[groupmembership.Alliance]

// Service owns exact direct membership decisions and serialized changes.
// Service 管理确切的直接成员判定及串行变更。
type Service = groupmembership.Service[groupmembership.Alliance]

// ParseGroupID validates a canonical Alliance group identifier.
// ParseGroupID 校验规范群组标识。
func ParseGroupID(raw string) (GroupID, error) {
	return groupmembership.ParseGroupID[groupmembership.Alliance](raw)
}

// ParseCharacterID validates the canonical game character identifier.
// ParseCharacterID 校验规范游戏角色标识。
func ParseCharacterID(raw string) (CharacterID, error) {
	return groupmembership.ParseCharacterID(raw)
}

// New provisions exactly one typed Alliance route and its authorized owner.
// New 仅配置一个确切类型的路由及对应授权拥有者。
func New(cfg Config) (*Service, error) {
	return groupmembership.New(cfg)
}
