package agent_test

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/ljyloi/lanparty/internal/agent"
	"github.com/ljyloi/lanparty/internal/agent/sdkbridge"
	"github.com/ljyloi/lanparty/internal/agent/tunnel"
	"github.com/ljyloi/lanparty/internal/server"
	"github.com/ljyloi/lanparty/pkg/protocol"
)

// TestE2E_GameServerEventBusAndLocalSDKBridge verifies the full real-world flow:
//  1. Host's local game SDK publishes "game.server.started" with "$self.virtual_ip" via loopback HTTP
//     after interactive app consent approval.
//  2. Server stamps authoritative peer identity & caches retained state.
//  3. Guest's local game SDK receives the event over loopback WS with expanded "10.10.0.1" and
//     sends an event_ack ("accepted") back to Host's game SDK.
//  4. Late-joining Guest C immediately receives the retained "game.server.started" snapshot.
func TestE2E_GameServerEventBusAndLocalSDKBridge(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	srvCfg := server.DefaultConfig()
	srvCfg.HTTPAddr = "127.0.0.1:0"
	srvCfg.UDPAddr = "127.0.0.1:0"
	srvCfg.GroupSecret = "e2e-event-secret"

	srv := server.New(srvCfg)
	httpAddr, _, _, err := srv.Start(ctx)
	if err != nil {
		t.Fatalf("start server: %v", err)
	}
	wsURL := (&url.URL{Scheme: "ws", Host: httpAddr, Path: "/ws"}).String()

	type sdkPeer struct {
		joined protocol.RoomJoinedResponse
		gw     *sdkbridge.Gateway
		info   sdkbridge.DiscoveryInfo
	}

	startSDKPeer := func(role protocol.Role, name string) *sdkPeer {
		memTUN := tunnel.NewMemoryTUN("ev-"+name, 1280)
		t.Cleanup(func() { _ = memTUN.Close() })

		var joinedMuResp protocol.RoomJoinedResponse
		readyCh := make(chan protocol.RoomJoinedResponse, 1)
		errCh := make(chan error, 1)

		var gw *sdkbridge.Gateway
		var err error
		gw, err = sdkbridge.NewGateway(sdkbridge.Config{
			ConfigDir:         t.TempDir(),
			RequireAppConsent: true,
			ConsentTimeout:    5 * time.Second,
			StatusProvider: func() sdkbridge.RoomStatusSnapshot {
				return sdkbridge.RoomStatusSnapshot{
					Connected:  joinedMuResp.PeerID != 0,
					RoomCode:   joinedMuResp.RoomCode,
					Role:       joinedMuResp.Role,
					PeerID:     joinedMuResp.PeerID,
					PlayerName: name,
					VirtualIP:  joinedMuResp.AssignedIP,
				}
			},
			OnConsentRequest: func(req sdkbridge.AppConsentRequest) {
				// Simulate user clicking "始终允许" in GUI consent banner.
				go func() {
					_ = gw.ResolveAppConsent(req.AppID, sdkbridge.AppStatusAllowed)
				}()
			},
		})
		if err != nil {
			t.Fatalf("NewGateway(%s): %v", name, err)
		}
		t.Cleanup(func() { _ = gw.Close() })
		info, err := gw.Start()
		if err != nil {
			t.Fatalf("Start gateway(%s): %v", name, err)
		}

		cfg := agent.DefaultConfig()
		cfg.ServerURL = wsURL
		cfg.GroupSecret = srvCfg.GroupSecret
		cfg.RoomCode = "game-sdk-party"
		cfg.Role = role
		cfg.PlayerName = name
		cfg.Game = "Minecraft"
		cfg.AdapterName = "ev-" + name

		go func() {
			a := agent.New(cfg,
				agent.WithCustomTUN(memTUN),
				agent.WithSDKGateway(gw),
				agent.WithOnReady(func(resp protocol.RoomJoinedResponse) {
					joinedMuResp = resp
					readyCh <- resp
				}),
			)
			errCh <- a.Run(ctx)
		}()

		select {
		case resp := <-readyCh:
			return &sdkPeer{joined: resp, gw: gw, info: info}
		case err := <-errCh:
			t.Fatalf("%s exited early: %v", name, err)
		case <-ctx.Done():
			t.Fatalf("timeout waiting for %s ready", name)
		}
		return nil
	}

	host := startSDKPeer(protocol.RoleHost, "Alice")
	guestB := startSDKPeer(protocol.RoleGuest, "Bob")

	// Allow signaling RunLoop to register initial event subscriptions on both agents.
	time.Sleep(150 * time.Millisecond)

	// Host game SDK opens local WS to receive event_ack.
	hostHdr := http.Header{}
	hostHdr.Set("Authorization", "Bearer "+host.info.Token)
	hostHdr.Set("X-LP-App-ID", "mc-bridge")
	hostHdr.Set("X-LP-App-Name", "Minecraft Bridge")
	hostWS, _, err := websocket.DefaultDialer.Dial(host.info.WSURL+"?topics=game.**", hostHdr)
	if err != nil {
		t.Fatalf("host game SDK WS dial: %v", err)
	}
	defer hostWS.Close()

	// Guest B game SDK opens local WS subscribing to "game.server.*".
	bobHdr := http.Header{}
	bobHdr.Set("Authorization", "Bearer "+guestB.info.Token)
	bobHdr.Set("X-LP-App-ID", "mc-bridge")
	bobHdr.Set("X-LP-App-Name", "Minecraft Bridge")
	bobWS, _, err := websocket.DefaultDialer.Dial(guestB.info.WSURL+"?topics=game.server.*", bobHdr)
	if err != nil {
		t.Fatalf("bob game SDK WS dial: %v", err)
	}
	defer bobWS.Close()

	time.Sleep(100 * time.Millisecond)

	// 1. Host's game SDK publishes game.server.started via local HTTP POST with "$self.virtual_ip".
	pubBody := `{
		"topic": "game.server.started",
		"scope": "room",
		"retain_key": "mc-world-1",
		"ttl_sec": 300,
		"payload": {
			"game_id": "minecraft",
			"title": "Alice 的模组服已开启",
			"connect_host": "$self.virtual_ip",
			"connect_port": 25565,
			"join_prompt": "是否立即加入 Alice 的服务器？"
		}
	}`
	req, _ := http.NewRequest(http.MethodPost, host.info.HTTPBase+"/events", bytes.NewBufferString(pubBody))
	req.Header.Set("Authorization", "Bearer "+host.info.Token)
	req.Header.Set("X-LP-App-ID", "mc-bridge")
	req.Header.Set("X-LP-App-Name", "Minecraft Bridge")
	req.Header.Set("Content-Type", "application/json")
	resp, err := (&http.Client{Timeout: 5 * time.Second}).Do(req)
	if err != nil {
		t.Fatalf("host SDK POST /events: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("host SDK POST /events status = %d, want 200", resp.StatusCode)
	}

	// 2. Guest B's game SDK receives game.server.started with authoritative 10.10.0.1!
	_ = bobWS.SetReadDeadline(time.Now().Add(4 * time.Second))
	_, raw, err := bobWS.ReadMessage()
	if err != nil {
		t.Fatalf("bob SDK WS read: %v", err)
	}
	var env protocol.Envelope
	if err := json.Unmarshal(raw, &env); err != nil || env.Type != protocol.MsgEventDeliver {
		t.Fatalf("bob expected event_deliver, got %s (err=%v)", string(raw), err)
	}
	evt, err := protocol.UnmarshalPayload[protocol.EventMessage](env)
	if err != nil {
		t.Fatalf("unmarshal bob event: %v", err)
	}
	if evt.Topic != "game.server.started" || evt.Source.VirtualIP != "10.10.0.1" || evt.Source.PlayerName != "Alice" {
		t.Fatalf("unexpected delivered event metadata: %+v", evt)
	}
	if !strings.Contains(string(evt.Payload), `"connect_host":"10.10.0.1"`) {
		t.Fatalf("expected expanded connect_host 10.10.0.1, got %s", string(evt.Payload))
	}

	// 3. Guest B's game SDK sends event_ack ("accepted") back to Host!
	ackFrame, _ := protocol.MarshalEnvelope(protocol.MsgEventAck, protocol.EventAck{
		EventID:      evt.EventID,
		TargetPeerID: evt.Source.PeerID,
		Status:       "accepted",
		Message:      "Bob 已点击自动加入",
	})
	if err := bobWS.WriteMessage(websocket.TextMessage, ackFrame); err != nil {
		t.Fatalf("bob send event_ack: %v", err)
	}

	// Host game SDK receives event_ack (skipping its own echoed event_deliver if any).
	var gotAck *protocol.EventAck
	deadline := time.Now().Add(4 * time.Second)
	for time.Now().Before(deadline) {
		_ = hostWS.SetReadDeadline(deadline)
		_, hRaw, err := hostWS.ReadMessage()
		if err != nil {
			t.Fatalf("host SDK WS read waiting for ack: %v", err)
		}
		var hEnv protocol.Envelope
		if err := json.Unmarshal(hRaw, &hEnv); err != nil {
			continue
		}
		if hEnv.Type == protocol.MsgEventAck {
			ack, _ := protocol.UnmarshalPayload[protocol.EventAck](hEnv)
			gotAck = &ack
			break
		}
	}
	if gotAck == nil || gotAck.Status != "accepted" || gotAck.FromName != "Bob" {
		t.Fatalf("host expected Bob accepted event_ack, got %+v", gotAck)
	}

	// 4. Late-joining Guest C joins room AFTER game.server.started was published and
	//    immediately receives the retained snapshot via its local SDK WS!
	guestC := startSDKPeer(protocol.RoleGuest, "Charlie")
	waitCondition(t, 4*time.Second, "Charlie retained game.server.started cached", func() bool {
		for _, e := range guestC.gw.RetainedEvents() {
			if e.Topic == "game.server.started" && e.RetainKey == "mc-world-1" {
				return true
			}
		}
		return false
	})

	charlieHdr := http.Header{}
	charlieHdr.Set("Authorization", "Bearer "+guestC.info.Token)
	charlieHdr.Set("X-LP-App-ID", "mc-bridge")
	charlieHdr.Set("X-LP-App-Name", "Minecraft Bridge")
	charlieWS, _, err := websocket.DefaultDialer.Dial(guestC.info.WSURL+"?topics=game.server.*&include_retained=true", charlieHdr)
	if err != nil {
		t.Fatalf("charlie game SDK WS dial: %v", err)
	}
	defer charlieWS.Close()

	_ = charlieWS.SetReadDeadline(time.Now().Add(3 * time.Second))
	_, cRaw, err := charlieWS.ReadMessage()
	if err != nil {
		t.Fatalf("charlie read retained snapshot: %v", err)
	}
	var cEnv protocol.Envelope
	if err := json.Unmarshal(cRaw, &cEnv); err != nil || cEnv.Type != protocol.MsgEventRetained {
		t.Fatalf("charlie expected event_retained, got %s (err=%v)", string(cRaw), err)
	}
	snap, _ := protocol.UnmarshalPayload[protocol.EventRetainedSnapshot](cEnv)
	if len(snap.Events) != 1 || snap.Events[0].Topic != "game.server.started" {
		t.Fatalf("unexpected charlie retained snapshot: %+v", snap)
	}

	cancel()
}
