package realtime_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"testing"
	"time"

	"github.com/centrifugal/centrifuge"
	"github.com/centrifugal/protocol"
	"github.com/gorilla/websocket"
)

type parityEncoding struct {
	subprotocol string
	messageType int
	encoder     func(*protocol.Command) ([]byte, error)
	decoder     func([]byte) parityReplyDecoder
}

type parityReplyDecoder interface {
	Decode() (*protocol.Reply, error)
}

type parityPeer struct {
	conn     *websocket.Conn
	encoding parityEncoding
	decoder  parityReplyDecoder
}

func TestCentrifugeProtocolParity(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	keys, topics, tenantIDs := makeTopics(t)
	transport, endpoint := startLocal(t, tenantIDs)

	encodings := []parityEncoding{
		{
			subprotocol: "centrifuge-json",
			messageType: websocket.TextMessage,
			encoder:     protocol.NewJSONCommandEncoder().Encode,
			decoder:     func(data []byte) parityReplyDecoder { return protocol.NewJSONReplyDecoder(data) },
		},
		{
			subprotocol: "centrifuge-protobuf",
			messageType: websocket.BinaryMessage,
			encoder:     protocol.NewProtobufCommandEncoder().Encode,
			decoder:     func(data []byte) parityReplyDecoder { return protocol.NewProtobufReplyDecoder(data) },
		},
	}
	type tenantPeer struct {
		*parityPeer
		tenant int
	}
	peers := make([]tenantPeer, 0, len(encodings)*len(tenantIDs))

	for _, codec := range encodings {
		t.Run(codec.subprotocol+"/unverified", func(t *testing.T) {
			p := openParityPeer(ctx, t, endpoint, codec)
			p.expectDenied(ctx, t, &protocol.Command{Id: 1, Connect: &protocol.ConnectRequest{Token: "unverified"}})
			p.closeNormally(ctx, t)
		})
		for tenant := range tenantIDs {
			p := openParityPeer(ctx, t, endpoint, codec)
			connect := p.exchange(ctx, t, &protocol.Command{Id: 1, Connect: &protocol.ConnectRequest{Token: tenantIDs[tenant]}})
			if connect.Error != nil || connect.Connect == nil || connect.Connect.Client == "" {
				t.Fatalf("%s tenant %d: expected verified connect reply, got %v", codec.subprotocol, tenant, connect)
			}
			p.expectDenied(ctx, t, &protocol.Command{Id: 2, Subscribe: &protocol.SubscribeRequest{Channel: topics[1-tenant]}})
			p.expectDenied(ctx, t, &protocol.Command{Id: 3, Subscribe: &protocol.SubscribeRequest{Channel: "general"}})
			subscribe := p.exchange(ctx, t, &protocol.Command{Id: 4, Subscribe: &protocol.SubscribeRequest{Channel: topics[tenant]}})
			if subscribe.Error != nil || subscribe.Subscribe == nil {
				t.Fatalf("%s tenant %d: expected successful subscribe reply, got %v", codec.subprotocol, tenant, subscribe)
			}
			p.expectDenied(ctx, t, &protocol.Command{
				Id: 5, Publish: &protocol.PublishRequest{Channel: topics[tenant], Data: []byte(`{"source":"client"}`)},
			})
			peers = append(peers, tenantPeer{parityPeer: p, tenant: tenant})
		}
	}

	// Interleave both tenants so any foreign event appears before a later valid one.
	// 交替发送两个租户的消息，使越界投递出现在后续有效消息之前。
	payloads := [2][2][]byte{
		{[]byte(`{"source":"server","tenant":"a","sequence":1,"text":"中文"}`), []byte(`{"source":"server","tenant":"a","sequence":2,"nested":{"ok":true}}`)},
		{[]byte(`{"source":"server","tenant":"b","sequence":1,"text":"中文"}`), []byte(`{"source":"server","tenant":"b","sequence":2,"nested":{"ok":true}}`)},
	}
	for sequence := range payloads[0] {
		for tenant := range tenantIDs {
			if err := transport.Publish(ctx, keys[tenant], payloads[tenant][sequence]); err != nil {
				t.Fatal(err)
			}
		}
	}
	// The extra in-band event lets the first tenant also observe any trailing foreign event.
	// 额外的同频道消息让第一个租户也能检查是否出现末尾越界投递。
	marker := []byte(`{"source":"server","tenant":"a","end":true}`)
	if err := transport.Publish(ctx, keys[0], marker); err != nil {
		t.Fatal(err)
	}
	for _, peer := range peers {
		for _, want := range payloads[peer.tenant] {
			peer.expectPublication(ctx, t, topics[peer.tenant], want)
		}
		if peer.tenant == 0 {
			peer.expectPublication(ctx, t, topics[0], marker)
		}
		peer.closeNormally(ctx, t)
	}
}

func openParityPeer(ctx context.Context, t *testing.T, endpoint string, encoding parityEncoding) *parityPeer {
	t.Helper()
	dialer := websocket.Dialer{
		HandshakeTimeout: connectionDeadline,
		Subprotocols:     []string{encoding.subprotocol},
	}
	conn, resp, err := dialer.DialContext(ctx, endpoint, nil)
	if err != nil {
		if resp != nil && resp.Body != nil {
			_ = resp.Body.Close()
		}
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	if got := conn.Subprotocol(); got != encoding.subprotocol {
		t.Fatalf("expected negotiated %q, got %q", encoding.subprotocol, got)
	}
	conn.SetReadLimit(64 * 1024)
	return &parityPeer{conn: conn, encoding: encoding}
}

func (p *parityPeer) exchange(ctx context.Context, t *testing.T, cmd *protocol.Command) *protocol.Reply {
	t.Helper()
	deadline, _ := ctx.Deadline()
	if err := p.conn.SetWriteDeadline(deadline); err != nil {
		t.Fatal(err)
	}
	packet, err := p.encoding.encoder(cmd)
	if err != nil {
		t.Fatal(err)
	}
	if err := p.conn.WriteMessage(p.encoding.messageType, packet); err != nil {
		t.Fatal(err)
	}
	reply, err := p.next(ctx)
	if err != nil {
		t.Fatalf("%s command %d: %v", p.encoding.subprotocol, cmd.Id, err)
	}
	if reply.Id != cmd.Id {
		t.Fatalf("%s expected reply id %d, got %v", p.encoding.subprotocol, cmd.Id, reply)
	}
	return reply
}

func (p *parityPeer) next(ctx context.Context) (*protocol.Reply, error) {
	deadline, _ := ctx.Deadline()
	if err := p.conn.SetReadDeadline(deadline); err != nil {
		return nil, err
	}
	for {
		if p.decoder != nil {
			if reply, err := p.decoder.Decode(); !errors.Is(err, io.EOF) {
				return reply, err
			}
		}
		kind, frame, err := p.conn.ReadMessage()
		if err != nil {
			return nil, err
		}
		if kind != p.encoding.messageType {
			return nil, fmt.Errorf("negotiated %s, received frame type %d", p.encoding.subprotocol, kind)
		}
		p.decoder = p.encoding.decoder(frame)
	}
}

func (p *parityPeer) expectDenied(ctx context.Context, t *testing.T, cmd *protocol.Command) {
	t.Helper()
	reply := p.exchange(ctx, t, cmd)
	if reply.Error == nil || reply.Error.Code != centrifuge.ErrorPermissionDenied.Code {
		t.Fatalf("%s command %d: expected typed permission denial, got %v", p.encoding.subprotocol, cmd.Id, reply)
	}
}

func (p *parityPeer) expectPublication(ctx context.Context, t *testing.T, channel string, want []byte) {
	t.Helper()
	reply, err := p.next(ctx)
	if err != nil {
		t.Fatalf("%s expected publication on %s: %v", p.encoding.subprotocol, channel, err)
	}
	push := reply.Push
	if reply.Id != 0 || reply.Error != nil || push == nil || push.Channel != channel ||
		push.Pub == nil || !bytes.Equal(push.Pub.Data, want) {
		t.Fatalf("%s expected only publication %s on %s, got %v", p.encoding.subprotocol, want, channel, reply)
	}
}

func (p *parityPeer) closeNormally(ctx context.Context, t *testing.T) {
	t.Helper()
	deadline, _ := ctx.Deadline()
	frame := websocket.FormatCloseMessage(websocket.CloseNormalClosure, "")
	if err := p.conn.WriteControl(websocket.CloseMessage, frame, deadline); err != nil {
		t.Fatal(err)
	}
	_, err := p.next(ctx)
	if !websocket.IsCloseError(err, websocket.CloseNormalClosure) {
		t.Fatalf("%s expected peer close acknowledgement, got %v", p.encoding.subprotocol, err)
	}
}
