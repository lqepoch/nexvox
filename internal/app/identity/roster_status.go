package identity

import "github.com/lqepoch/nexvox/internal/domain/channel"

// MaxRosterStatusSubjects bounds one authorized roster observation.
// MaxRosterStatusSubjects 限制一次获准名册观测的对象数量。
const MaxRosterStatusSubjects = 8

// RosterStatusSubject identifies a current, authorized actor and its exact event membership version.
// RosterStatusSubject 表示当前获准主体及其确切的活动成员版本。
type RosterStatusSubject struct {
	Actor   ProtectedActor
	Version channel.GroupMembershipVersion
}
