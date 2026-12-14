package server

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/ljyloi/lanparty/pkg/protocol"
)

func dialSignalingWS(t *testing.T, httpAddr string) *websocket.Conn {
	t.Helper()
	wsURL := (&url.URL{Scheme: "ws", Host: httpAddr, Path: "/ws"}).String()
	conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("dial /ws failed: %v", err)
	}
	return conn
}

func dialEventsWS(t *testing.T, httpAddr, bearer string, extraHeaders http.Header) (*websocket.Conn, *http.Response, error) {
	t.Helper()
	wsURL := (&url.URL{Scheme: "ws", Host: httpAddr, Path: "/ws/events"}).String()
	h := http.Header{}
	for k, vals := range extraHeaders {
		for _, v := range vals {
			h.Add(k, v)
		}
	}
	if bearer != "" {
		h.Set("Authorization", "Bearer "+bearer)
	}
	return websocket.DefaultDialer.Dial(wsURL, h)
}

func joinRoomHelper(t *testing.T, conn *websocket.Conn, req protocol.JoinRoomRequest) protocol.RoomJoinedResponse {
	t.Helper()
	sendEnvelope(t, conn, protocol.MsgJoinRoom, req)
	env := readUntilType(t, conn, protocol.MsgRoomJoined)
	resp, err := protocol.UnmarshalPayload[protocol.RoomJoinedResponse](env)
	if err != nil {
		t.Fatalf("unmarshal room_joined: %v", err)
	}
	return resp
}

func readEventDeliver(t *testing.T, conn *websocket.Conn) protocol.EventMessage {
	t.Helper()
	env := readUntilType(t, conn, protocol.MsgEventDeliver)
	evt, err := protocol.UnmarshalPayload[protocol.EventMessage](env)
	if err != nil {
		t.Fatalf("unmarshal event_deliver: %v", err)
	}
	return evt
}

func readEventDeliverMatching(t *testing.T, conn *websocket.Conn, pred func(protocol.EventMessage) bool) protocol.EventMessage {
	t.Helper()
	for i := 0; i < 16; i++ {
		env := readEnvelope(t, conn)
		if env.Type != protocol.MsgEventDeliver {
			continue
		}
		evt, err := protocol.UnmarshalPayload[protocol.EventMessage](env)
		if err != nil {
			t.Fatalf("unmarshal event_deliver: %v", err)
		}
		if pred(evt) {
			return evt
		}
	}
	t.Fatal("did not receive matching event_deliver")
	return protocol.EventMessage{}
}

func expectPongWithoutEvent(t *testing.T, conn *websocket.Conn) {
	t.Helper()
	sendEnvelope(t, conn, protocol.MsgPing, nil)
	for i := 0; i < 8; i++ {
		env := readEnvelope(t, conn)
		if env.Type == protocol.MsgEventDeliver {
			t.Fatalf("expected no event_deliver before pong, got: %s", string(env.Payload))
		}
		if env.Type == protocol.MsgPong {
			return
		}
	}
	t.Fatal("did not receive pong")
}

func TestEventBusRoomPubSubWildcardsAndUnsubscribe(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	cfg := DefaultConfig()
	cfg.HTTPAddr = "127.0.0.1:0"
	cfg.UDPAddr = "127.0.0.1:0"
	cfg.ReconnectGrace = 0

	srv := New(cfg)
	httpAddr, _, _, err := srv.Start(ctx)
	if err != nil {
		t.Fatalf("server start: %v", err)
	}

	host := dialSignalingWS(t, httpAddr)
	defer host.Close()
	hostJoined := joinRoomHelper(t, host, protocol.JoinRoomRequest{
		RoomCode:   "mc-room",
		Role:       protocol.RoleHost,
		PlayerName: "Alice",
		WGPubKey:   "host-pk-1",
	})

	guest1 := dialSignalingWS(t, httpAddr)
	defer guest1.Close()
	joinRoomHelper(t, guest1, protocol.JoinRoomRequest{
		RoomCode:   "mc-room",
		Role:       protocol.RoleGuest,
		PlayerName: "Bob",
		WGPubKey:   "guest-pk-1",
	})

	guest2 := dialSignalingWS(t, httpAddr)
	defer guest2.Close()
	joinRoomHelper(t, guest2, protocol.JoinRoomRequest{
		RoomCode:   "mc-room",
		Role:       protocol.RoleGuest,
		PlayerName: "Charlie",
		WGPubKey:   "guest-pk-2",
	})

	// Another isolated room should never receive events from mc-room.
	otherRoomHost := dialSignalingWS(t, httpAddr)
	defer otherRoomHost.Close()
	joinRoomHelper(t, otherRoomHost, protocol.JoinRoomRequest{
		RoomCode:   "other-room",
		Role:       protocol.RoleHost,
		PlayerName: "Dave",
		WGPubKey:   "other-pk-1",
	})

	// guest1 subscribes to single-segment wildcard "game.server.*"
	sendEnvelope(t, guest1, protocol.MsgEventSubscribe, protocol.EventSubscribeRequest{
		Scope:  protocol.EventScopeRoom,
		Topics: []string{"game.server.*"},
	})
	// guest2 subscribes to multi-segment wildcard "game.**"
	sendEnvelope(t, guest2, protocol.MsgEventSubscribe, protocol.EventSubscribeRequest{
		Scope:  protocol.EventScopeRoom,
		Topics: []string{"game.**"},
	})
	// otherRoomHost subscribes to "**" in other-room
	sendEnvelope(t, otherRoomHost, protocol.MsgEventSubscribe, protocol.EventSubscribeRequest{
		Scope:  protocol.EventScopeRoom,
		Topics: []string{"**"},
	})

	// Wait until subscriptions are processed (ping/pong barrier).
	for _, c := range []*websocket.Conn{guest1, guest2, otherRoomHost} {
		sendEnvelope(t, c, protocol.MsgPing, nil)
		readUntilType(t, c, protocol.MsgPong)
	}

	// 1. Publish "game.server.started" -> both guest1 and guest2 receive it; otherRoomHost does not.
	sendEnvelope(t, host, protocol.MsgEventPublish, protocol.EventPublishRequest{
		Topic:   protocol.TopicGameServerStarted,
		AppID:   "mc-forge-bridge",
		AppName: "Forge Bridge",
		Payload: json.RawMessage(`{"port":25565,"version":"1.20.4"}`),
	})

	evt1 := readEventDeliver(t, guest1)
	if evt1.Topic != protocol.TopicGameServerStarted || evt1.Scope != protocol.EventScopeRoom || evt1.RoomCode != "mc-room" {
		t.Fatalf("unexpected guest1 event: %+v", evt1)
	}
	if !strings.HasPrefix(evt1.EventID, "evt_") || evt1.TimestampMs <= 0 {
		t.Fatalf("expected evt_* EventID and TimestampMs, got %+v", evt1)
	}
	if evt1.Source.PeerID != hostJoined.PeerID || evt1.Source.PlayerName != "Alice" || evt1.Source.VirtualIP != "10.10.0.1" {
		t.Fatalf("unexpected authoritative source: %+v", evt1.Source)
	}
	if evt1.Source.Kind != "client_sdk" || evt1.Source.AppID != "mc-forge-bridge" {
		t.Fatalf("unexpected source app metadata: %+v", evt1.Source)
	}

	evt2 := readEventDeliver(t, guest2)
	if evt2.EventID != evt1.EventID {
		t.Fatalf("expected identical event_id across subscribers: %s vs %s", evt1.EventID, evt2.EventID)
	}
	expectPongWithoutEvent(t, otherRoomHost)

	// 2. Publish deeper topic "game.server.mod.sync" -> only guest2 ("game.**") receives it, NOT guest1 ("game.server.*").
	sendEnvelope(t, host, protocol.MsgEventPublish, protocol.EventPublishRequest{
		Topic:   "game.server.mod.sync",
		Payload: json.RawMessage(`{"mods":12}`),
	})
	evtDeep := readEventDeliver(t, guest2)
	if evtDeep.Topic != "game.server.mod.sync" {
		t.Fatalf("expected game.server.mod.sync on guest2, got %s", evtDeep.Topic)
	}
	expectPongWithoutEvent(t, guest1)

	// 3. Unsubscribe guest2 and verify no further delivery.
	sendEnvelope(t, guest2, protocol.MsgEventUnsubscribe, protocol.EventUnsubscribeRequest{
		Scope:  protocol.EventScopeRoom,
		Topics: []string{"game.**"},
	})
	sendEnvelope(t, guest2, protocol.MsgPing, nil)
	readUntilType(t, guest2, protocol.MsgPong)

	sendEnvelope(t, host, protocol.MsgEventPublish, protocol.EventPublishRequest{
		Topic:   protocol.TopicGameServerStopped,
		Payload: json.RawMessage(`{}`),
	})
	evtStop := readEventDeliver(t, guest1)
	if evtStop.Topic != protocol.TopicGameServerStopped {
		t.Fatalf("expected game.server.stopped on guest1, got %s", evtStop.Topic)
	}
	expectPongWithoutEvent(t, guest2)
}

func TestEventBusRetainedSnapshotAndAutoDeleteOnLeaveAndRoomClose(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	cfg := DefaultConfig()
	cfg.HTTPAddr = "127.0.0.1:0"
	cfg.UDPAddr = "127.0.0.1:0"
	cfg.ReconnectGrace = 50 * time.Millisecond

	srv := New(cfg)
	httpAddr, _, _, err := srv.Start(ctx)
	if err != nil {
		t.Fatalf("server start: %v", err)
	}

	host := dialSignalingWS(t, httpAddr)
	defer host.Close()
	hostJoined := joinRoomHelper(t, host, protocol.JoinRoomRequest{
		RoomCode:   "sticky-room",
		Role:       protocol.RoleHost,
		PlayerName: "HostAlice",
		WGPubKey:   "host-pk-sticky",
	})

	// Host publishes a retained game server event before any guest joins.
	sendEnvelope(t, host, protocol.MsgEventPublish, protocol.EventPublishRequest{
		Topic:     protocol.TopicGameServerStarted,
		AppID:     "mc-bridge",
		RetainKey: "mc-25565",
		TTLSec:    600,
		Payload:   json.RawMessage(`{"port":25565,"motd":"Hello LAN"}`),
	})
	sendEnvelope(t, host, protocol.MsgPing, nil)
	readUntilType(t, host, protocol.MsgPong)

	// Late-joining Guest1 subscribes with include_retained=true and receives the retained snapshot.
	guest1 := dialSignalingWS(t, httpAddr)
	defer guest1.Close()
	guest1Joined := joinRoomHelper(t, guest1, protocol.JoinRoomRequest{
		RoomCode:   "sticky-room",
		Role:       protocol.RoleGuest,
		PlayerName: "GuestBob",
		WGPubKey:   "guest1-pk-sticky",
	})

	sendEnvelope(t, guest1, protocol.MsgEventSubscribe, protocol.EventSubscribeRequest{
		Scope:           protocol.EventScopeRoom,
		Topics:          []string{"game.**"},
		IncludeRetained: true,
	})
	snapEnv := readUntilType(t, guest1, protocol.MsgEventRetained)
	snap, err := protocol.UnmarshalPayload[protocol.EventRetainedSnapshot](snapEnv)
	if err != nil {
		t.Fatalf("unmarshal event_retained: %v", err)
	}
	if snap.Scope != protocol.EventScopeRoom || snap.RoomCode != "sticky-room" || len(snap.Events) != 1 {
		t.Fatalf("unexpected retained snapshot: %+v", snap)
	}
	if snap.Events[0].Topic != protocol.TopicGameServerStarted ||
		snap.Events[0].RetainKey != "mc-25565" ||
		snap.Events[0].Source.PeerID != hostJoined.PeerID ||
		snap.Events[0].Source.VirtualIP != "10.10.0.1" {
		t.Fatalf("unexpected retained event: %+v", snap.Events[0])
	}

	// Host also subscribes to game.** so host observes guest1's retained event and auto-delete.
	sendEnvelope(t, host, protocol.MsgEventSubscribe, protocol.EventSubscribeRequest{
		Scope:  protocol.EventScopeRoom,
		Topics: []string{"game.**"},
	})
	sendEnvelope(t, host, protocol.MsgPing, nil)
	readUntilType(t, host, protocol.MsgPong)

	// Guest1 publishes its own retained event.
	sendEnvelope(t, guest1, protocol.MsgEventPublish, protocol.EventPublishRequest{
		Topic:     "game.player.ready",
		RetainKey: "bob-ready",
		Payload:   json.RawMessage(`{"ready":true}`),
	})
	readyEvt := readEventDeliverMatching(t, host, func(e protocol.EventMessage) bool {
		return e.Topic == "game.player.ready" && !e.Deleted
	})
	if readyEvt.Source.PeerID != guest1Joined.PeerID || readyEvt.Source.VirtualIP != "10.10.0.2" {
		t.Fatalf("unexpected guest1 ready source: %+v", readyEvt.Source)
	}

	// Guest1 disconnects permanently (after grace expires) -> host MUST receive Deleted: true for bob-ready!
	_ = guest1.Close()
	delEvt := readEventDeliverMatching(t, host, func(e protocol.EventMessage) bool {
		return e.Topic == "game.player.ready" && e.Deleted
	})
	if delEvt.RetainKey != "bob-ready" || !delEvt.Deleted {
		t.Fatalf("expected deleted event for bob-ready, got %+v", delEvt)
	}

	// Verify bob-ready is removed from retained store while host's mc-25565 remains.
	_, retainedCount := srv.events.Stats()
	if retainedCount != 1 {
		t.Fatalf("expected 1 retained event remaining after guest1 leave, got %d", retainedCount)
	}

	// Guest2 joins and subscribes to game.** before host closes room.
	guest2 := dialSignalingWS(t, httpAddr)
	defer guest2.Close()
	joinRoomHelper(t, guest2, protocol.JoinRoomRequest{
		RoomCode:   "sticky-room",
		Role:       protocol.RoleGuest,
		PlayerName: "GuestCarol",
		WGPubKey:   "guest2-pk-sticky",
	})
	sendEnvelope(t, guest2, protocol.MsgEventSubscribe, protocol.EventSubscribeRequest{
		Scope:           protocol.EventScopeRoom,
		Topics:          []string{"game.**"},
		IncludeRetained: true,
	})
	snap2Env := readUntilType(t, guest2, protocol.MsgEventRetained)
	snap2, _ := protocol.UnmarshalPayload[protocol.EventRetainedSnapshot](snap2Env)
	if len(snap2.Events) != 1 || snap2.Events[0].RetainKey != "mc-25565" {
		t.Fatalf("expected only host retained event for guest2, got %+v", snap2.Events)
	}

	// Host explicitly leaves room -> room closes -> guest2 receives Deleted: true for mc-25565 and store becomes empty!
	sendEnvelope(t, host, protocol.MsgLeaveRoom, nil)
	closeDelEvt := readEventDeliverMatching(t, guest2, func(e protocol.EventMessage) bool {
		return e.Topic == protocol.TopicGameServerStarted && e.Deleted
	})
	if closeDelEvt.RetainKey != "mc-25565" || !closeDelEvt.Deleted {
		t.Fatalf("expected deleted event on room close, got %+v", closeDelEvt)
	}
	_, retainedAfterClose := srv.events.Stats()
	if retainedAfterClose != 0 {
		t.Fatalf("expected 0 retained events after room close, got %d", retainedAfterClose)
	}
}

func TestEventBusSpoofingProtectionSystemTopicRejectionAndPayloadLimit(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	cfg := DefaultConfig()
	cfg.HTTPAddr = "127.0.0.1:0"
	cfg.UDPAddr = "127.0.0.1:0"
	cfg.ReconnectGrace = 0
	cfg.DisableLobbyEventPublish = true

	srv := New(cfg)
	httpAddr, _, _, err := srv.Start(ctx)
	if err != nil {
		t.Fatalf("server start: %v", err)
	}

	host := dialSignalingWS(t, httpAddr)
	defer host.Close()
	joinRoomHelper(t, host, protocol.JoinRoomRequest{
		RoomCode:   "sec-room",
		Role:       protocol.RoleHost,
		PlayerName: "RealHost",
		WGPubKey:   "host-sec-pk",
	})

	guest := dialSignalingWS(t, httpAddr)
	defer guest.Close()
	guestJoined := joinRoomHelper(t, guest, protocol.JoinRoomRequest{
		RoomCode:   "sec-room",
		Role:       protocol.RoleGuest,
		PlayerName: "RealGuest",
		WGPubKey:   "guest-sec-pk",
	})

	sendEnvelope(t, host, protocol.MsgEventSubscribe, protocol.EventSubscribeRequest{
		Scope:  protocol.EventScopeRoom,
		Topics: []string{"**"},
	})
	sendEnvelope(t, host, protocol.MsgPing, nil)
	readUntilType(t, host, protocol.MsgPong)

	// 1. Spoofing test: guest sends raw JSON containing spoofed source/peer_id/virtual_ip fields.
	spoofedEnvelope := map[string]any{
		"type": protocol.MsgEventPublish,
		"payload": map[string]any{
			"topic":       "game.server.started",
			"scope":       "room",
			"peer_id":     999999,
			"virtual_ip":  "10.10.0.1",
			"player_name": "FakeHost",
			"source": map[string]any{
				"kind":        "system",
				"peer_id":     1,
				"player_name": "FakeHost",
				"virtual_ip":  "10.10.0.1",
			},
			"payload": map[string]any{"port": 25565},
		},
	}
	rawSpoof, _ := json.Marshal(spoofedEnvelope)
	if err := guest.WriteMessage(websocket.TextMessage, rawSpoof); err != nil {
		t.Fatalf("write spoofed frame: %v", err)
	}
	delivered := readEventDeliverMatching(t, host, func(e protocol.EventMessage) bool {
		return e.Topic == "game.server.started"
	})
	if delivered.Source.PeerID != guestJoined.PeerID ||
		delivered.Source.PlayerName != "RealGuest" ||
		delivered.Source.VirtualIP != "10.10.0.2" ||
		delivered.Source.Kind == "system" {
		t.Fatalf("spoofing protection failed; got source %+v", delivered.Source)
	}

	// 2. Non-system client publishing system.* topic MUST be rejected with forbidden.
	sendEnvelope(t, guest, protocol.MsgEventPublish, protocol.EventPublishRequest{
		Topic:   protocol.TopicSystemRoomCreated,
		Payload: json.RawMessage(`{"fake":true}`),
	})
	errEnv := readUntilType(t, guest, protocol.MsgError)
	ep, _ := protocol.UnmarshalPayload[protocol.ErrorPayload](errEnv)
	if ep.Code != "forbidden" {
		t.Fatalf("expected forbidden for system.* publish, got %+v", ep)
	}

	// 3. Payload > 16 KiB MUST be rejected with payload_too_large.
	bigStr := strings.Repeat("A", protocol.MaxEventPayloadBytes+100)
	bigPayload, _ := json.Marshal(map[string]string{"blob": bigStr})
	sendEnvelope(t, guest, protocol.MsgEventPublish, protocol.EventPublishRequest{
		Topic:   "game.chat",
		Payload: bigPayload,
	})
	bigErrEnv := readUntilType(t, guest, protocol.MsgError)
	bigEP, _ := protocol.UnmarshalPayload[protocol.ErrorPayload](bigErrEnv)
	if bigEP.Code != "payload_too_large" {
		t.Fatalf("expected payload_too_large, got %+v", bigEP)
	}

	// 4. Lobby publish disabled policy MUST reject lobby publish from room client.
	sendEnvelope(t, guest, protocol.MsgEventPublish, protocol.EventPublishRequest{
		Scope:   protocol.EventScopeLobby,
		Topic:   "custom.announce",
		Payload: json.RawMessage(`{}`),
	})
	lobbyErrEnv := readUntilType(t, guest, protocol.MsgError)
	lobbyEP, _ := protocol.UnmarshalPayload[protocol.ErrorPayload](lobbyErrEnv)
	if lobbyEP.Code != "forbidden" {
		t.Fatalf("expected forbidden when DisableLobbyEventPublish=true, got %+v", lobbyEP)
	}
}

func TestEventBusPublishRateLimiting(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	cfg := DefaultConfig()
	cfg.HTTPAddr = "127.0.0.1:0"
	cfg.UDPAddr = "127.0.0.1:0"
	cfg.ReconnectGrace = 0

	srv := New(cfg)
	httpAddr, _, _, err := srv.Start(ctx)
	if err != nil {
		t.Fatalf("server start: %v", err)
	}

	host := dialSignalingWS(t, httpAddr)
	defer host.Close()
	joinRoomHelper(t, host, protocol.JoinRoomRequest{
		RoomCode:   "rate-room",
		Role:       protocol.RoleHost,
		PlayerName: "Spammer",
		WGPubKey:   "rate-pk",
	})

	// Send 25 publishes immediately (burst is 20 -> at least the last ones must trigger rate_limited).
	for i := 0; i < 25; i++ {
		sendEnvelope(t, host, protocol.MsgEventPublish, protocol.EventPublishRequest{
			Topic:   "game.tick",
			Payload: json.RawMessage(fmt.Sprintf(`{"n":%d}`, i)),
		})
	}
	errEnv := readUntilType(t, host, protocol.MsgError)
	ep, _ := protocol.UnmarshalPayload[protocol.ErrorPayload](errEnv)
	if ep.Code != "rate_limited" {
		t.Fatalf("expected rate_limited error after exceeding burst 20, got %+v", ep)
	}
}

func TestEventBusHTTPAndWSBotScopedTokens(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	cfg := DefaultConfig()
	cfg.HTTPAddr = "127.0.0.1:0"
	cfg.UDPAddr = "127.0.0.1:0"
	cfg.GroupSecret = "party-secret"
	cfg.ReconnectGrace = 0
	cfg.EventTokens = []EventTokenConfig{
		{
			Token:   "bot-secret-room-a",
			AppID:   "discord-bot",
			AppName: "Discord Relay Bot",
			Scopes: []string{
				"lobby:read",
				"event:publish:bot.*",
				"event:subscribe:system.room.*",
				"event:subscribe:game.**",
			},
			Rooms: []string{"room-a", "lobby"},
		},
		{
			Token:   "readonly-bot-token",
			AppID:   "readonly-bot",
			AppName: "Readonly Watcher",
			Scopes:  []string{"event:subscribe:system.room.*"},
		},
	}

	srv := New(cfg)
	httpAddr, _, _, err := srv.Start(ctx)
	if err != nil {
		t.Fatalf("server start: %v", err)
	}

	// 1. Bad token on POST /api/v1/events -> 401
	postEvent := func(token string, body any) (*http.Response, map[string]any) {
		raw, _ := json.Marshal(body)
		req, _ := http.NewRequest(http.MethodPost, "http://"+httpAddr+"/api/v1/events", bytes.NewReader(raw))
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("POST /api/v1/events: %v", err)
		}
		defer resp.Body.Close()
		var out map[string]any
		_ = json.NewDecoder(resp.Body).Decode(&out)
		return resp, out
	}

	resp, _ := postEvent("wrong-token", protocol.EventPublishRequest{
		Scope: protocol.EventScopeRoom, RoomCode: "room-a", Topic: "bot.announce",
	})
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("bad token HTTP status = %d, want 401", resp.StatusCode)
	}

	// 2. Forbidden scope on POST /api/v1/events -> 403
	resp, _ = postEvent("bot-secret-room-a", protocol.EventPublishRequest{
		Scope: protocol.EventScopeRoom, RoomCode: "room-a", Topic: "game.server.started",
	})
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("forbidden topic scope HTTP status = %d, want 403", resp.StatusCode)
	}

	// 3. Forbidden room on POST /api/v1/events -> 403
	resp, _ = postEvent("bot-secret-room-a", protocol.EventPublishRequest{
		Scope: protocol.EventScopeRoom, RoomCode: "room-b", Topic: "bot.announce",
	})
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("forbidden room HTTP status = %d, want 403", resp.StatusCode)
	}

	// 4. system.* publish via Bot HTTP -> 403
	resp, _ = postEvent("bot-secret-room-a", protocol.EventPublishRequest{
		Scope: protocol.EventScopeLobby, Topic: protocol.TopicSystemRoomCreated,
	})
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("system.* via HTTP status = %d, want 403", resp.StatusCode)
	}

	// 5. WS /ws/events bad token -> 401, evil Origin -> 403
	if conn, wsResp, err := dialEventsWS(t, httpAddr, "bad-token", nil); err == nil {
		conn.Close()
		t.Fatal("expected /ws/events with bad token to fail")
	} else if wsResp == nil || wsResp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401 for bad token on /ws/events, got resp=%v err=%v", wsResp, err)
	}

	evilHeaders := http.Header{"Origin": []string{"https://evil.example"}}
	if conn, wsResp, err := dialEventsWS(t, httpAddr, "bot-secret-room-a", evilHeaders); err == nil {
		conn.Close()
		t.Fatal("expected /ws/events with evil Origin to fail")
	} else if wsResp == nil || wsResp.StatusCode != http.StatusForbidden {
		t.Fatalf("expected 403 for evil Origin on /ws/events, got resp=%v err=%v", wsResp, err)
	}

	// 6. Connect valid Bot WS and test ping/pong, allowed & forbidden subscriptions, and built-in system.* delivery!
	botWS, _, err := dialEventsWS(t, httpAddr, "bot-secret-room-a", nil)
	if err != nil {
		t.Fatalf("dial /ws/events failed: %v", err)
	}
	defer botWS.Close()

	sendEnvelope(t, botWS, protocol.MsgPing, nil)
	readUntilType(t, botWS, protocol.MsgPong)

	// Forbidden subscribe scope ("custom.**" not granted) -> MsgError forbidden
	sendEnvelope(t, botWS, protocol.MsgEventSubscribe, protocol.EventSubscribeRequest{
		Scope:    protocol.EventScopeRoom,
		RoomCode: "room-a",
		Topics:   []string{"custom.**"},
	})
	subErr := readUntilType(t, botWS, protocol.MsgError)
	if ep, _ := protocol.UnmarshalPayload[protocol.ErrorPayload](subErr); ep.Code != "forbidden" {
		t.Fatalf("expected forbidden for unauthorized subscribe pattern, got %+v", ep)
	}

	// Forbidden room subscribe ("room-b" not in Rooms allowlist) -> MsgError forbidden
	sendEnvelope(t, botWS, protocol.MsgEventSubscribe, protocol.EventSubscribeRequest{
		Scope:    protocol.EventScopeRoom,
		RoomCode: "room-b",
		Topics:   []string{"game.**"},
	})
	roomErr := readUntilType(t, botWS, protocol.MsgError)
	if ep, _ := protocol.UnmarshalPayload[protocol.ErrorPayload](roomErr); ep.Code != "forbidden" {
		t.Fatalf("expected forbidden for unauthorized room subscribe, got %+v", ep)
	}

	// Allowed subscribe: lobby system.room.* and room-a game.**
	sendEnvelope(t, botWS, protocol.MsgEventSubscribe, protocol.EventSubscribeRequest{
		Scope:  protocol.EventScopeLobby,
		Topics: []string{"system.room.*"},
	})
	sendEnvelope(t, botWS, protocol.MsgEventSubscribe, protocol.EventSubscribeRequest{
		Scope:    protocol.EventScopeRoom,
		RoomCode: "room-a",
		Topics:   []string{"game.**"},
	})
	sendEnvelope(t, botWS, protocol.MsgPing, nil)
	readUntilType(t, botWS, protocol.MsgPong)

	// Host creates room-a -> Bot receives built-in system.room.created!
	host := dialSignalingWS(t, httpAddr)
	defer host.Close()
	joinRoomHelper(t, host, protocol.JoinRoomRequest{
		RoomCode:    "room-a",
		GroupSecret: "party-secret",
		Role:        protocol.RoleHost,
		PlayerName:  "Alice",
		Game:        "Minecraft",
		WGPubKey:    "host-bot-pk",
	})

	createdEvt := readEventDeliverMatching(t, botWS, func(e protocol.EventMessage) bool {
		return e.Topic == protocol.TopicSystemRoomCreated
	})
	if createdEvt.Scope != protocol.EventScopeLobby || createdEvt.RoomCode != "room-a" || createdEvt.Source.Kind != "system" {
		t.Fatalf("unexpected system.room.created event: %+v", createdEvt)
	}

	// Host subscribes to bot.* in room-a, then Bot publishes via POST /api/v1/events -> 200 OK {event_id, delivered: 1}
	sendEnvelope(t, host, protocol.MsgEventSubscribe, protocol.EventSubscribeRequest{
		Scope:  protocol.EventScopeRoom,
		Topics: []string{"bot.*"},
	})
	sendEnvelope(t, host, protocol.MsgPing, nil)
	readUntilType(t, host, protocol.MsgPong)

	resp, out := postEvent("bot-secret-room-a", protocol.EventPublishRequest{
		Scope:    protocol.EventScopeRoom,
		RoomCode: "room-a",
		Topic:    "bot.announce",
		Payload:  json.RawMessage(`{"text":"Match starts in 5m"}`),
	})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("allowed POST /api/v1/events status = %d, body = %+v", resp.StatusCode, out)
	}
	evtID, _ := out["event_id"].(string)
	if !strings.HasPrefix(evtID, "evt_") || out["delivered"] != float64(1) {
		t.Fatalf("unexpected POST /api/v1/events response: %+v", out)
	}

	botMsg := readEventDeliver(t, host)
	if botMsg.EventID != evtID || botMsg.Source.Kind != "bot" || botMsg.Source.AppID != "discord-bot" || botMsg.Source.AppName != "Discord Relay Bot" {
		t.Fatalf("unexpected bot event delivered to host: %+v", botMsg)
	}

	// Bot publishes via WS /ws/events (allowed topic) -> host receives it
	sendEnvelope(t, botWS, protocol.MsgEventPublish, protocol.EventPublishRequest{
		Scope:    protocol.EventScopeRoom,
		RoomCode: "room-a",
		Topic:    "bot.ping",
		Payload:  json.RawMessage(`{"ok":true}`),
	})
	wsBotMsg := readEventDeliver(t, host)
	if wsBotMsg.Topic != "bot.ping" || wsBotMsg.Source.AppID != "discord-bot" {
		t.Fatalf("unexpected WS bot publish event: %+v", wsBotMsg)
	}

	// GET /api/rooms with lobby:read bearer token -> 200 OK; without lobby:read -> 403
	reqOK, _ := http.NewRequest(http.MethodGet, "http://"+httpAddr+"/api/rooms", nil)
	reqOK.Header.Set("Authorization", "Bearer bot-secret-room-a")
	respRooms, err := http.DefaultClient.Do(reqOK)
	if err != nil {
		t.Fatal(err)
	}
	respRooms.Body.Close()
	if respRooms.StatusCode != http.StatusOK {
		t.Fatalf("GET /api/rooms with lobby:read token status = %d, want 200", respRooms.StatusCode)
	}

	reqNoScope, _ := http.NewRequest(http.MethodGet, "http://"+httpAddr+"/api/rooms", nil)
	reqNoScope.Header.Set("Authorization", "Bearer readonly-bot-token")
	respNoScope, err := http.DefaultClient.Do(reqNoScope)
	if err != nil {
		t.Fatal(err)
	}
	respNoScope.Body.Close()
	if respNoScope.StatusCode != http.StatusForbidden {
		t.Fatalf("GET /api/rooms without lobby:read token status = %d, want 403", respNoScope.StatusCode)
	}

	// Check /api/stats reports event_bus metrics accurately.
	reqStats, _ := http.NewRequest(http.MethodGet, "http://"+httpAddr+"/api/stats", nil)
	reqStats.Header.Set(protocol.GroupSecretHeader, "party-secret")
	respStats, err := http.DefaultClient.Do(reqStats)
	if err != nil {
		t.Fatal(err)
	}
	defer respStats.Body.Close()
	var statsBody map[string]any
	if err := json.NewDecoder(respStats.Body).Decode(&statsBody); err != nil {
		t.Fatalf("decode stats: %v", err)
	}
	ebStats, ok := statsBody["event_bus"].(map[string]any)
	if !ok {
		t.Fatalf("missing event_bus in /api/stats: %+v", statsBody)
	}
	if ebStats["active_subscribers"].(float64) < 2 {
		t.Fatalf("expected >= 2 active_subscribers in /api/stats, got %+v", ebStats)
	}

	// Host closes room-a -> Bot receives built-in system.room.closed!
	sendEnvelope(t, host, protocol.MsgLeaveRoom, nil)
	closedEvt := readEventDeliverMatching(t, botWS, func(e protocol.EventMessage) bool {
		return e.Topic == protocol.TopicSystemRoomClosed
	})
	if closedEvt.RoomCode != "room-a" || closedEvt.Scope != protocol.EventScopeLobby {
		t.Fatalf("unexpected system.room.closed event: %+v", closedEvt)
	}
}

func TestEventBusAckDeliveryAndSystemShelfMemberEvents(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	cfg := DefaultConfig()
	cfg.HTTPAddr = "127.0.0.1:0"
	cfg.UDPAddr = "127.0.0.1:0"
	cfg.ReconnectGrace = 0

	srv := New(cfg)
	httpAddr, _, _, err := srv.Start(ctx)
	if err != nil {
		t.Fatalf("server start: %v", err)
	}

	host := dialSignalingWS(t, httpAddr)
	defer host.Close()
	hostJoined := joinRoomHelper(t, host, protocol.JoinRoomRequest{
		RoomCode:   "ack-room",
		Role:       protocol.RoleHost,
		PlayerName: "HostAlice",
		WGPubKey:   "ack-host-pk",
	})

	// Host subscribes to system.** in room to verify member_joined, shelf.updated, member_left.
	sendEnvelope(t, host, protocol.MsgEventSubscribe, protocol.EventSubscribeRequest{
		Scope:  protocol.EventScopeRoom,
		Topics: []string{"system.**"},
	})
	sendEnvelope(t, host, protocol.MsgPing, nil)
	readUntilType(t, host, protocol.MsgPong)

	guest := dialSignalingWS(t, httpAddr)
	defer guest.Close()
	guestJoined := joinRoomHelper(t, guest, protocol.JoinRoomRequest{
		RoomCode:   "ack-room",
		Role:       protocol.RoleGuest,
		PlayerName: "GuestBob",
		WGPubKey:   "ack-guest-pk",
	})

	// 1. Built-in system.room.member_joined
	joinedSys := readEventDeliverMatching(t, host, func(e protocol.EventMessage) bool {
		return e.Topic == protocol.TopicSystemMemberJoined
	})
	if joinedSys.RoomCode != "ack-room" || joinedSys.Source.Kind != "system" {
		t.Fatalf("unexpected member_joined event: %+v", joinedSys)
	}

	// 2. Built-in system.shelf.updated on shelf publish
	sendEnvelope(t, host, protocol.MsgShelfPublish, protocol.ShelfPublishRequest{
		Item: protocol.ShelfItem{
			ShareID:    "modpack-1",
			Name:       "mods.zip",
			Kind:       "file",
			TotalBytes: 1024,
			FileCount:  1,
		},
	})
	shelfSys := readEventDeliverMatching(t, host, func(e protocol.EventMessage) bool {
		return e.Topic == protocol.TopicSystemShelfUpdated
	})
	if shelfSys.RoomCode != "ack-room" {
		t.Fatalf("unexpected system.shelf.updated: %+v", shelfSys)
	}

	// 3. event_ack delivery with authoritative FromPeerID & FromName overwrite (spoofed values ignored)
	sendEnvelope(t, guest, protocol.MsgEventAck, protocol.EventAck{
		EventID:      "evt_123456",
		TargetPeerID: hostJoined.PeerID,
		Status:       "accepted",
		Message:      "joining minecraft now",
		AppID:        "mc-launcher",
		FromPeerID:   999999,
		FromName:     "SpoofedName",
	})
	ackEnv := readUntilType(t, host, protocol.MsgEventAck)
	ack, err := protocol.UnmarshalPayload[protocol.EventAck](ackEnv)
	if err != nil {
		t.Fatalf("unmarshal event_ack: %v", err)
	}
	if ack.EventID != "evt_123456" || ack.Status != "accepted" || ack.Message != "joining minecraft now" {
		t.Fatalf("unexpected event_ack payload: %+v", ack)
	}
	if ack.FromPeerID != guestJoined.PeerID || ack.FromName != "GuestBob" {
		t.Fatalf("expected authoritative FromPeerID=%d FromName=GuestBob, got %+v", guestJoined.PeerID, ack)
	}

	// 4. Built-in system.room.member_left when guest leaves
	sendEnvelope(t, guest, protocol.MsgLeaveRoom, nil)
	leftSys := readEventDeliverMatching(t, host, func(e protocol.EventMessage) bool {
		return e.Topic == protocol.TopicSystemMemberLeft
	})
	if leftSys.RoomCode != "ack-room" {
		t.Fatalf("unexpected member_left event: %+v", leftSys)
	}
}

func TestEventBusRetainedEvictionAndLoadTokensFile(t *testing.T) {
	// Test retained cap eviction (32 per room -> 33rd evicts oldest).
	bus := newEventBus(nil)
	for i := 1; i <= 33; i++ {
		_, _, err := bus.Publish(eventPublishOptions{
			req: protocol.EventPublishRequest{
				Topic:     "game.state",
				Scope:     protocol.EventScopeRoom,
				RetainKey: fmt.Sprintf("key-%02d", i),
				Payload:   json.RawMessage(fmt.Sprintf(`{"i":%d}`, i)),
			},
			scope:       protocol.EventScopeRoom,
			roomCode:    "cap-room",
			ownerPeerID: 1,
		})
		if err != nil {
			t.Fatalf("publish %d: %v", i, err)
		}
	}
	snap := bus.RetainedSnapshot(protocol.EventScopeRoom, "cap-room", []string{"**"}, nil)
	if len(snap) != eventMaxRetainedPerRoom {
		t.Fatalf("expected %d retained events after cap eviction, got %d", eventMaxRetainedPerRoom, len(snap))
	}
	if snap[0].RetainKey != "key-02" || snap[len(snap)-1].RetainKey != "key-33" {
		t.Fatalf("expected key-01 evicted and key-02..key-33 retained; got first=%s last=%s", snap[0].RetainKey, snap[len(snap)-1].RetainKey)
	}

	// Test concurrent publish/subscribe/unsubscribe under -race.
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j := 0; j < 25; j++ {
				_, _, _ = bus.Publish(eventPublishOptions{
					req: protocol.EventPublishRequest{
						Topic:     "game.concurrent",
						Scope:     protocol.EventScopeRoom,
						RetainKey: fmt.Sprintf("k-%d-%d", id, j%4),
						Payload:   json.RawMessage(`{"ok":true}`),
					},
					scope:       protocol.EventScopeRoom,
					roomCode:    "race-room",
					ownerPeerID: uint64(id + 1),
				})
				_ = bus.RetainedSnapshot(protocol.EventScopeRoom, "race-room", []string{"game.*"}, nil)
				_, _ = bus.Stats()
			}
		}(g)
	}
	wg.Wait()

	// Test LoadEventTokensFile.
	dir := t.TempDir()
	validPath := filepath.Join(dir, "tokens.json")
	if err := os.WriteFile(validPath, []byte(`[{"token":"tok-1","app_id":"bot1","app_name":"Bot One","scopes":["event:publish:*"]}]`), 0o600); err != nil {
		t.Fatal(err)
	}
	tokens, err := LoadEventTokensFile(validPath)
	if err != nil || len(tokens) != 1 || tokens[0].AppID != "bot1" {
		t.Fatalf("LoadEventTokensFile valid: tokens=%+v err=%v", tokens, err)
	}

	invalidPath := filepath.Join(dir, "bad.json")
	if err := os.WriteFile(invalidPath, []byte(`[{"token":"","app_id":"bad"}]`), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadEventTokensFile(invalidPath); err == nil {
		t.Fatal("expected error for empty token in tokens file")
	}
}
