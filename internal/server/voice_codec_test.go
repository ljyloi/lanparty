package server

import (
	"context"
	"testing"

	"github.com/ljyloi/lanparty/pkg/protocol"
)

func TestVoiceCodecNegotiationAndLegacyFallback(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	cfg := DefaultConfig()
	cfg.HTTPAddr = "127.0.0.1:0"
	cfg.UDPAddr = "127.0.0.1:0"

	srv := New(cfg)
	httpAddr, _, _, err := srv.Start(ctx)
	if err != nil {
		t.Fatalf("server start failed: %v", err)
	}

	// 1. Alice joins lobby voice with SupportsOpus=true -> channel negotiates VoiceCodecOpus.
	aliceWS := dialTestWS(t, httpAddr)
	defer aliceWS.Close()
	sendEnvelope(t, aliceWS, protocol.MsgVoiceJoin, protocol.VoiceJoinRequest{
		ChannelID:    "lobby:general",
		PlayerName:   "Alice",
		VoicePubKey:  "alice-vpk",
		SupportsOpus: true,
	})
	aliceJoined, err := protocol.UnmarshalPayload[protocol.VoiceJoinedResponse](readUntilType(t, aliceWS, protocol.MsgVoiceJoined))
	if err != nil {
		t.Fatalf("unmarshal alice joined: %v", err)
	}
	if aliceJoined.Route.Codec != protocol.VoiceCodecOpus {
		t.Fatalf("alice initial codec = %d, want VoiceCodecOpus (%d)", aliceJoined.Route.Codec, protocol.VoiceCodecOpus)
	}

	// 2. Bob joins with SupportsOpus=true -> stays VoiceCodecOpus.
	bobWS := dialTestWS(t, httpAddr)
	defer bobWS.Close()
	sendEnvelope(t, bobWS, protocol.MsgVoiceJoin, protocol.VoiceJoinRequest{
		ChannelID:    "lobby:general",
		PlayerName:   "Bob",
		VoicePubKey:  "bob-vpk",
		SupportsOpus: true,
	})
	bobJoined, err := protocol.UnmarshalPayload[protocol.VoiceJoinedResponse](readUntilType(t, bobWS, protocol.MsgVoiceJoined))
	if err != nil {
		t.Fatalf("unmarshal bob joined: %v", err)
	}
	if bobJoined.Route.Codec != protocol.VoiceCodecOpus {
		t.Fatalf("bob joined codec = %d, want VoiceCodecOpus", bobJoined.Route.Codec)
	}
	_ = readUntilType(t, aliceWS, protocol.MsgVoiceRoster)

	// 3. Legacy v0.7.0 client Carol joins (SupportsOpus=false) -> downgrades whole channel to VoiceCodecADPCM24k.
	carolWS := dialTestWS(t, httpAddr)
	defer carolWS.Close()
	sendEnvelope(t, carolWS, protocol.MsgVoiceJoin, protocol.VoiceJoinRequest{
		ChannelID:    "lobby:general",
		PlayerName:   "CarolLegacy",
		VoicePubKey:  "carol-vpk",
		SupportsOpus: false,
	})
	carolJoined, err := protocol.UnmarshalPayload[protocol.VoiceJoinedResponse](readUntilType(t, carolWS, protocol.MsgVoiceJoined))
	if err != nil {
		t.Fatalf("unmarshal carol joined: %v", err)
	}
	if carolJoined.Route.Codec != protocol.VoiceCodecADPCM24k {
		t.Fatalf("carol joined codec = %d, want VoiceCodecADPCM24k", carolJoined.Route.Codec)
	}
	aliceDowngrade, err := protocol.UnmarshalPayload[protocol.VoiceRouteUpdate](readUntilType(t, aliceWS, protocol.MsgVoiceRouteUpdate))
	if err != nil {
		t.Fatalf("unmarshal alice downgrade route: %v", err)
	}
	if aliceDowngrade.Codec != protocol.VoiceCodecADPCM24k {
		t.Fatalf("alice downgrade codec = %d, want VoiceCodecADPCM24k", aliceDowngrade.Codec)
	}
	bobDowngrade, err := protocol.UnmarshalPayload[protocol.VoiceRouteUpdate](readUntilType(t, bobWS, protocol.MsgVoiceRouteUpdate))
	if err != nil {
		t.Fatalf("unmarshal bob downgrade route: %v", err)
	}
	if bobDowngrade.Codec != protocol.VoiceCodecADPCM24k {
		t.Fatalf("bob downgrade codec = %d, want VoiceCodecADPCM24k", bobDowngrade.Codec)
	}

	// 4. Legacy Carol leaves -> server automatically upgrades Alice & Bob back to VoiceCodecOpus!
	sendEnvelope(t, carolWS, protocol.MsgVoiceLeave, protocol.VoiceLeaveRequest{ChannelID: "lobby:general"})

	aliceUpgrade, err := protocol.UnmarshalPayload[protocol.VoiceRouteUpdate](readUntilType(t, aliceWS, protocol.MsgVoiceRouteUpdate))
	if err != nil {
		t.Fatalf("unmarshal alice upgrade route: %v", err)
	}
	if aliceUpgrade.Codec != protocol.VoiceCodecOpus {
		t.Fatalf("alice upgrade codec = %d, want VoiceCodecOpus", aliceUpgrade.Codec)
	}
	bobUpgrade, err := protocol.UnmarshalPayload[protocol.VoiceRouteUpdate](readUntilType(t, bobWS, protocol.MsgVoiceRouteUpdate))
	if err != nil {
		t.Fatalf("unmarshal bob upgrade route: %v", err)
	}
	if bobUpgrade.Codec != protocol.VoiceCodecOpus {
		t.Fatalf("bob upgrade codec = %d, want VoiceCodecOpus", bobUpgrade.Codec)
	}
}
