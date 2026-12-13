package centrifuge

import (
	"testing"
	"time"

	"github.com/lqepoch/nexvox/internal/app/identity"
	"github.com/lqepoch/nexvox/internal/app/sessionregistry"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
)

func TestSelfConnectionHandleAndControlRequireTheWholeBinding(t *testing.T) {
	tenant, _ := channel.ParseTenantID("current-tenant")
	otherTenant, _ := channel.ParseTenantID("other-tenant")
	world, _ := channel.ParseWorldID("current-world")
	otherWorld, _ := channel.ParseWorldID("other-world")
	account, _ := identity.ParseUserID("current-account")
	otherAccount, _ := identity.ParseUserID("other-account")
	character, _ := message.ParseID("same-character")
	a := identity.ProtectedActor{Tenant: tenant, Account: account, Character: character, World: world, Generation: 3, Revision: 7}
	req := selfConnectionRequest{Tenant: tenant.String(), Account: account.String(), Character: character.String(),
		World: world.String(), Generation: 3, Revision: 7, Deadline: time.Now().Add(time.Second).UnixMilli()}
	c := &connectionControl{key: [32]byte{1}}
	ref := c.reference(a, "internal-test-socket-id")
	if !req.valid(time.Now()) || !req.matches(a) || !sessionregistry.ValidConnectionReference(ref) ||
		ref != c.reference(a, "internal-test-socket-id") {
		t.Fatal("exact binding did not form a stable local connection reference")
	}
	for _, alter := range []func(*identity.ProtectedActor){
		func(p *identity.ProtectedActor) { p.Account = otherAccount },
		func(p *identity.ProtectedActor) { p.Tenant = otherTenant },
		func(p *identity.ProtectedActor) { p.World = otherWorld },
		func(p *identity.ProtectedActor) { p.Generation++ },
		func(p *identity.ProtectedActor) { p.Revision++ },
	} {
		changed := a
		alter(&changed)
		if req.matches(changed) || c.reference(changed, "internal-test-socket-id") == ref {
			t.Fatal("reused native client id crossed a binding boundary")
		}
	}
	if c.reference(a, "second-socket") == ref || (&connectionControl{key: [32]byte{2}}).reference(a, "internal-test-socket-id") == ref {
		t.Fatal("reference is not distinct by owning node and native client")
	}
	req.Deadline = time.Now().Add(-time.Second).UnixMilli()
	if req.valid(time.Now()) {
		t.Fatal("an expired correlation command could still enter native control")
	}
}
