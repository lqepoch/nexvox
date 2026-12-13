package centrifuge

import (
	"sync/atomic"

	upstream "github.com/centrifugal/centrifuge"
	"github.com/centrifugal/protocol"

	"github.com/lqepoch/nexvox/internal/app/sessionregistry"
)

type protectedDelivery struct {
	registration       atomic.Pointer[sessionregistry.Registration]
	group              atomic.Pointer[ownedGroupProof]
	recovery           atomic.Pointer[ownedRecoveryFloor]
	selfCloseRequested atomic.Bool
}

func protectedTransportWrite(client *upstream.Client, event upstream.TransportWriteEvent) bool {
	switch event.FrameType {
	case protocol.FrameTypePushPublication, protocol.FrameTypePushMessage, protocol.FrameTypePushJoin, protocol.FrameTypePushLeave:
		connected, _ := client.Context().Value(subjectKey{}).(connectionSubject)
		if connected.delivery == nil {
			return false
		}
		// This is the transport-dequeue boundary, not authority to enqueue or enable a route.
		// 这是传输出队边界，不授予入队或开启路由的权限。
		return connected.delivery.registration.Load().LocallyFresh()
	default:
		return true
	}
}
