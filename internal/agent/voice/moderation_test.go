package voice

import (
	"math"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ljyloi/lanparty/pkg/protocol"
	"github.com/ljyloi/lanparty/pkg/roomcrypto"
)

func makeLoudSpeechFrame() []int16 {
	pcm := make([]int16, FrameSamples)
	for i := range pcm {
		pcm[i] = int16(12000 * math.Sin(2*math.Pi*440*float64(i)/SampleRate))
	}
	return pcm
}

func TestVoiceEngine_ServerMutedBlocksTransmitAndDropsInboundSpoof(t *testing.T) {
	var sentPackets atomic.Int32
	sender, err := NewEngine(Config{
		LocalPeerID:  101,
		SessionToken: 9001,
		Codec:        protocol.VoiceCodecADPCM24k,
		Settings:     DefaultSettings(),
		SendVPS: func(frame []byte) error {
			if protocol.ClassifyPacket(frame) == protocol.PacketVoiceData {
				sentPackets.Add(1)
			}
			return nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer sender.Close()

	receiver, err := NewEngine(Config{
		LocalPeerID:  202,
		SessionToken: 9002,
		Codec:        protocol.VoiceCodecADPCM24k,
		Settings:     DefaultSettings(),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer receiver.Close()

	// Share an E2EE room key between sender and receiver.
	var key [32]byte
	for i := range key {
		key[i] = byte(i + 1)
	}
	if err := sender.cipher.SetEpochKey(1, key); err != nil {
		t.Fatal(err)
	}
	if err := receiver.cipher.SetEpochKey(1, key); err != nil {
		t.Fatal(err)
	}

	route := protocol.VoiceRouteUpdate{
		ChannelID:    "room-1",
		ActiveHub:    protocol.VoiceHubVPS,
		VPSChannelID: 77,
		Codec:        protocol.VoiceCodecADPCM24k,
	}
	sender.ApplyRouteUpdate(route)
	receiver.ApplyRouteUpdate(route)

	// Mark sender (101) as ServerMuted in roster on both engines.
	mutedRoster := protocol.VoiceRosterEvent{
		ChannelID: "room-1",
		Members: []protocol.VoiceMember{
			{PeerID: 101, PlayerName: "MutedPeer", ServerMuted: true},
			{PeerID: 202, PlayerName: "Listener"},
		},
	}
	sender.ApplyRoster(mutedRoster)
	receiver.ApplyRoster(mutedRoster)

	if snap := sender.Snapshot(); !snap.ServerMuted {
		t.Fatalf("expected sender Snapshot().ServerMuted == true")
	}

	// Sender must NOT transmit any PacketVoiceData while server-muted.
	loud := makeLoudSpeechFrame()
	for i := 0; i < 6; i++ {
		if err := sender.FeedCapturePCM(loud); err != nil {
			t.Fatalf("FeedCapturePCM failed: %v", err)
		}
	}
	if got := sentPackets.Load(); got != 0 {
		t.Fatalf("expected 0 transmitted packets while server-muted, got %d", got)
	}

	// Even if a modified sender forges and sends a valid encrypted PacketVoiceData frame,
	// receiver MUST drop it while sender is marked ServerMuted in roster.
	adpcm := NewADPCM24kCodec()
	rawPayload := adpcm.Encode(loud)
	flags := protocol.WithVoiceCodec(protocol.VoiceFlagSpeaking, protocol.VoiceCodecADPCM24k)
	epoch, ct, err := sender.cipher.EncryptVoice(77, 101, 1, FrameSamples, flags, rawPayload)
	if err != nil {
		t.Fatal(err)
	}
	wire := protocol.EncodeVoiceFrame(protocol.VoiceFrame{
		SessionToken: 9001,
		ChannelID:    77,
		SenderPeerID: 101,
		Epoch:        epoch,
		Seq:          1,
		Timestamp:    FrameSamples,
		Flags:        flags,
		Payload:      ct,
	})
	receiver.HandleInboundUDP(protocol.PacketVoiceData, nil, wire)

	recSnap := receiver.Snapshot()
	if len(recSnap.Peers) != 1 || !recSnap.Peers[0].ServerMuted || recSnap.Peers[0].Speaking {
		t.Fatalf("expected receiver to drop audio from server-muted peer, got %+v", recSnap.Peers)
	}

	// Lifting server-mute restores sender transmission.
	unmutedRoster := protocol.VoiceRosterEvent{
		ChannelID: "room-1",
		Members: []protocol.VoiceMember{
			{PeerID: 101, PlayerName: "MutedPeer", ServerMuted: false},
			{PeerID: 202, PlayerName: "Listener"},
		},
	}
	sender.ApplyRoster(unmutedRoster)
	for i := 0; i < 4; i++ {
		if err := sender.FeedCapturePCM(loud); err != nil {
			t.Fatalf("FeedCapturePCM after unmute failed: %v", err)
		}
	}
	if got := sentPackets.Load(); got == 0 {
		t.Fatalf("expected packets to transmit after owner lifts server-mute")
	}
}

func TestHostSFU_DropsServerMutedPeerDataButRepliesToPing(t *testing.T) {
	sfu, err := NewHostSFU("127.0.0.1:0", 88)
	if err != nil {
		t.Fatal(err)
	}
	defer sfu.Close()

	sfu.SetMembers([]uint64{101, 202})
	sfu.SetMutedPeers([]uint64{101})

	peerA, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 0})
	if err != nil {
		t.Fatal(err)
	}
	defer peerA.Close()

	peerB, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 0})
	if err != nil {
		t.Fatal(err)
	}
	defer peerB.Close()

	sfuAddr := sfu.Addr()

	// Both peers send VoicePing -> HostSFU must still reply to muted peerA's ping!
	pingA := protocol.EncodeVoicePingFrame(protocol.VoicePingFrame{ChannelID: 88, SenderPeerID: 101, Nonce: 1})
	pingB := protocol.EncodeVoicePingFrame(protocol.VoicePingFrame{ChannelID: 88, SenderPeerID: 202, Nonce: 2})
	_, _ = peerA.WriteToUDP(pingA, sfuAddr)
	_, _ = peerB.WriteToUDP(pingB, sfuAddr)

	buf := make([]byte, 512)
	_ = peerA.SetReadDeadline(time.Now().Add(time.Second))
	if n, _, err := peerA.ReadFromUDP(buf); err != nil || protocol.ClassifyPacket(buf[:n]) != protocol.PacketVoicePong {
		t.Fatalf("expected VoicePong for muted peerA, n=%d err=%v", n, err)
	}
	_ = peerB.SetReadDeadline(time.Now().Add(time.Second))
	if n, _, err := peerB.ReadFromUDP(buf); err != nil || protocol.ClassifyPacket(buf[:n]) != protocol.PacketVoicePong {
		t.Fatalf("expected VoicePong for peerB, n=%d err=%v", n, err)
	}

	// Muted peerA sends VoiceData -> HostSFU must NOT forward to peerB.
	cipher := roomcrypto.NewVoiceCipher()
	var k [32]byte
	_ = cipher.SetEpochKey(1, k)
	epoch, ct, err := cipher.EncryptVoice(88, 101, 1, 960, 0, []byte("hello"))
	if err != nil {
		t.Fatal(err)
	}
	dataA := protocol.EncodeVoiceFrame(protocol.VoiceFrame{
		ChannelID: 88, SenderPeerID: 101, Epoch: epoch, Seq: 1, Timestamp: 960, Payload: ct,
	})
	_, _ = peerA.WriteToUDP(dataA, sfuAddr)

	_ = peerB.SetReadDeadline(time.Now().Add(150 * time.Millisecond))
	if n, _, err := peerB.ReadFromUDP(buf); err == nil {
		t.Fatalf("expected HostSFU to drop VoiceData from muted peerA, but peerB received %d bytes", n)
	}
	if st := sfu.Stats(); st.PacketsForwarded != 0 {
		t.Fatalf("expected 0 forwarded packets from muted peer, got %+v", st)
	}

	// Unmute peerA -> VoiceData is now forwarded to peerB.
	sfu.SetMutedPeers(nil)
	_, _ = peerA.WriteToUDP(dataA, sfuAddr)
	_ = peerB.SetReadDeadline(time.Now().Add(time.Second))
	if n, _, err := peerB.ReadFromUDP(buf); err != nil || protocol.ClassifyPacket(buf[:n]) != protocol.PacketVoiceData {
		t.Fatalf("expected forwarded VoiceData after unmute, n=%d err=%v", n, err)
	}
}

func TestVoiceEngine_ServerMuteFlushesBufferedPlayback(t *testing.T) {
	receiver, err := NewEngine(Config{
		LocalPeerID:  202,
		SessionToken: 9002,
		Codec:        protocol.VoiceCodecADPCM24k,
		Settings:     DefaultSettings(),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer receiver.Close()

	var key [32]byte
	for i := range key {
		key[i] = byte(i + 7)
	}
	if err := receiver.cipher.SetEpochKey(1, key); err != nil {
		t.Fatal(err)
	}

	receiver.ApplyRouteUpdate(protocol.VoiceRouteUpdate{
		ChannelID:    "room-flush",
		ActiveHub:    protocol.VoiceHubVPS,
		VPSChannelID: 99,
		Codec:        protocol.VoiceCodecADPCM24k,
	})
	receiver.ApplyRoster(protocol.VoiceRosterEvent{
		ChannelID: "room-flush",
		Members: []protocol.VoiceMember{
			{PeerID: 101, PlayerName: "Speaker", ServerMuted: false},
			{PeerID: 202, PlayerName: "Listener", ServerMuted: false},
		},
	})

	// Push several loud audio frames into peer 101's jitter buffer while unmuted.
	adpcm := NewADPCM24kCodec()
	loud := makeLoudSpeechFrame()
	flags := protocol.WithVoiceCodec(protocol.VoiceFlagSpeaking, protocol.VoiceCodecADPCM24k)
	for seq := uint16(1); seq <= 5; seq++ {
		rawPayload := adpcm.Encode(loud)
		epoch, ct, err := receiver.cipher.EncryptVoice(99, 101, seq, uint32(seq)*FrameSamples, flags, rawPayload)
		if err != nil {
			t.Fatal(err)
		}
		wire := protocol.EncodeVoiceFrame(protocol.VoiceFrame{
			SessionToken: 9001,
			ChannelID:    99,
			SenderPeerID: 101,
			Epoch:        epoch,
			Seq:          seq,
			Timestamp:    uint32(seq) * FrameSamples,
			Flags:        flags,
			Payload:      ct,
		})
		receiver.HandleInboundUDP(protocol.PacketVoiceData, nil, wire)
	}

	// Transition peer 101 to ServerMuted=true; buffered audio must be flushed immediately.
	receiver.ApplyRoster(protocol.VoiceRosterEvent{
		ChannelID: "room-flush",
		Members: []protocol.VoiceMember{
			{PeerID: 101, PlayerName: "Speaker", ServerMuted: true},
			{PeerID: 202, PlayerName: "Listener", ServerMuted: false},
		},
	})

	for i := 0; i < 4; i++ {
		mixed := receiver.PullPlaybackPCM()
		if rms := FrameRMS(mixed); rms > 0.0001 {
			t.Fatalf("expected silent playback immediately after server-mute flush (frame %d rms=%f)", i, rms)
		}
	}
}
