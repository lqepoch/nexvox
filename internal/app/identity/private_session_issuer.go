package identity

import (
	"context"

	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
)

// DirectoryVersion is the versioned authority observation returned by a trusted directory.
// DirectoryVersion 是可信目录返回的版本化权威观察。
type DirectoryVersion struct {
	Tag, Incarnation          message.ID
	Revision, AccountRevision uint64
}

func (v DirectoryVersion) valid() bool {
	return v.Tag.String() != "" && v.Incarnation.String() != "" && v.Revision > 0 && v.AccountRevision > 0
}

// VerifiedDirectoryBinding can only be minted after the common Cognito verifier and trusted resolver agree.
// VerifiedDirectoryBinding 只能在通用 Cognito 验证器与可信解析器达成一致后签发。
type VerifiedDirectoryBinding struct {
	tenant  channel.TenantID
	user    UserID
	version DirectoryVersion
}

// StorageSnapshot binds the issued actor to the independently verified current mapping data.
// StorageSnapshot 将已签发主体绑定到独立验证的当前关联数据。
func (b VerifiedDirectoryBinding) StorageSnapshot(actor ProtectedActor) (DirectoryVersion, bool) {
	if !b.version.valid() || actor.Tenant != b.tenant || actor.Account != b.user {
		return DirectoryVersion{}, false
	}
	return b.version, true
}

func (VerifiedDirectoryBinding) String() string   { return "[redacted directory binding]" }
func (VerifiedDirectoryBinding) GoString() string { return "[redacted directory binding]" }

// PrivateAnchorSessionStore is the explicit opt-in owner for atomic session and DM anchor issuance.
// PrivateAnchorSessionStore 是显式启用的原子会话及私信锚点签发所有者。
type PrivateAnchorSessionStore interface {
	ProtectedSessionStore
	SealedSessionStore
	IssuePrivateAnchor(context.Context, SessionDigest, IssuedSession, SessionBinding, VerifiedDirectoryBinding) error
}

type privateSessionIssuer struct {
	accounts *Authenticator
	store    PrivateAnchorSessionStore
}

// NewPrivateAnchorSessions opts into verified Cognito-to-private-anchor issuance without legacy fallback.
// NewPrivateAnchorSessions 显式启用已验证 Cognito 到私信锚点的签发，不回退到旧版。
func NewPrivateAnchorSessions(accounts *Authenticator, store PrivateAnchorSessionStore, cfg SessionConfig) (*ProtectedSessions, error) {
	if accounts == nil || store == nil {
		return nil, ErrInvalidConfig
	}
	s, err := NewProtectedSessions(accounts, store, cfg)
	if err != nil {
		return nil, err
	}
	s.private = &privateSessionIssuer{accounts: accounts, store: store}
	return s, nil
}

// HasPrivateAnchor reports whether this owner requires atomic private anchor issuance.
// HasPrivateAnchor 返回该所有者是否要求原子签发私信锚点。
func (s *ProtectedSessions) HasPrivateAnchor() bool {
	return s != nil && s.private != nil
}

// PrivateAudienceIsolatedFrom reports whether an anchored session remains distinct from the ordinary host audience.
// PrivateAudienceIsolatedFrom 检查带锚点的会话是否与同租户普通主机的受众隔离。
func (s *ProtectedSessions) PrivateAudienceIsolatedFrom(world SessionConfig) bool {
	return s.HasPrivateAnchor() && s.config.Tenant == world.Tenant && s.config.Audience != world.Audience
}
