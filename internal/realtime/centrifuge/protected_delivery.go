package centrifuge

import (
	"sync/atomic"

	upstream "github.com/centrifugal/centrifuge"
	"github.com/centrifugal/protocol"

	"github.com/lqepoch/nexvox/internal/app/sessionregistry"
)

type protectedDelivery struct {
	registration       atomic.Pointer[sessionregistry.Registration]
	groups             atomic.Pointer[groupProofSnapshot]
	recovery           atomic.Pointer[ownedRecoveryFloor]
	selfCloseRequested atomic.Bool
}

// Copy-on-write keeps transport dequeue allocation-free while bounding each socket's group proof slots.
// 写时复制为每条连接限定群频道权限槽位，并保持传输出队不分配内存。
const protectedMaxGroupSubscriptions = 8

type groupProofSlot struct {
	topic string
	proof *ownedGroupProof
}

type groupProofSnapshot struct {
	slots [protectedMaxGroupSubscriptions]groupProofSlot
}

func (d *protectedDelivery) groupProof(topic string) *ownedGroupProof {
	if d == nil || topic == "" {
		return nil
	}
	snapshot := d.groups.Load()
	if snapshot == nil {
		return nil
	}
	for _, slot := range snapshot.slots {
		if slot.topic == topic {
			return slot.proof
		}
	}
	return nil
}

func (d *protectedDelivery) saveGroupProof(topic string, proof *ownedGroupProof) bool {
	if d == nil || topic == "" || proof == nil {
		return false
	}
	for {
		current := d.groups.Load()
		exact := 0
		if current != nil {
			empty := -1
			exact = -1
			for n, slot := range current.slots {
				if slot.topic == topic {
					exact = n
					break
				}
				if slot.topic == "" && empty == -1 {
					empty = n
				}
			}
			if exact == -1 {
				exact = empty
			}
			if exact == -1 {
				return false
			}
		}
		next := new(groupProofSnapshot)
		if current != nil {
			*next = *current
		}
		next.slots[exact] = groupProofSlot{topic: topic, proof: proof}
		if d.groups.CompareAndSwap(current, next) {
			return true
		}
	}
}

func (d *protectedDelivery) dropGroupProof(topic string) {
	if d == nil || topic == "" {
		return
	}
	var expected *ownedGroupProof
	for {
		current := d.groups.Load()
		if current == nil {
			return
		}
		exact := -1
		for n, slot := range current.slots {
			if slot.topic == topic {
				exact = n
				if expected == nil {
					expected = slot.proof
				}
				break
			}
		}
		if exact == -1 || current.slots[exact].proof != expected {
			return
		}
		next := new(groupProofSnapshot)
		*next = *current
		next.slots[exact] = groupProofSlot{}
		if d.groups.CompareAndSwap(current, next) {
			return
		}
	}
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
