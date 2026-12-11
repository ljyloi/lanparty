package protocol

import (
	"bytes"
	"encoding/binary"
	"testing"
)

func TestClassifyPacket(t *testing.T) {
	// STUN Binding Request (0x00 0x01) with RFC 5389 magic cookie
	stunReq := make([]byte, 20)
	stunReq[0], stunReq[1] = 0x00, 0x01
	binary.BigEndian.PutUint32(stunReq[4:8], STUNMagicCookie)

	// STUN Binding Response (0x01 0x01) - shares 0x01 first byte with WireGuard Handshake Initiation!
	stunResp := make([]byte, 20)
	stunResp[0], stunResp[1] = 0x01, 0x01
	binary.BigEndian.PutUint32(stunResp[4:8], STUNMagicCookie)

	// WireGuard Handshake Initiation (type 1, reserved 0,0,0)
	wgInit := make([]byte, 148)
	wgInit[0] = 0x01

	// WireGuard Transport Data (type 4, reserved 0,0,0)
	wgData := make([]byte, 32)
	wgData[0] = 0x04

	// Relay frame
	relay := EncodeRelayFrame(RelayFrame{SessionToken: 1, TargetPeerID: 2, Payload: wgData})

	// Punch ping / pong
	ping := EncodePunchFrame(PunchFrame{IsPong: false, Nonce: 42})
	pong := EncodePunchFrame(PunchFrame{IsPong: true, Nonce: 42})

	// STUN with 8-byte attribute body (28 bytes total, 4-byte aligned)
	stunWithAttr := make([]byte, 28)
	stunWithAttr[0], stunWithAttr[1] = 0x00, 0x01
	binary.BigEndian.PutUint16(stunWithAttr[2:4], 8)
	binary.BigEndian.PutUint32(stunWithAttr[4:8], STUNMagicCookie)

	// Invalid STUN: mismatched body length (claims 8 bytes but total is 20)
	stunBadLen := make([]byte, 20)
	stunBadLen[0], stunBadLen[1] = 0x00, 0x01
	binary.BigEndian.PutUint16(stunBadLen[2:4], 8)
	binary.BigEndian.PutUint32(stunBadLen[4:8], STUNMagicCookie)

	// Invalid STUN: non-4-byte aligned body length
	stunUnaligned := make([]byte, 22)
	stunUnaligned[0], stunUnaligned[1] = 0x00, 0x01
	binary.BigEndian.PutUint16(stunUnaligned[2:4], 2)
	binary.BigEndian.PutUint32(stunUnaligned[4:8], STUNMagicCookie)

	cases := []struct {
		name string
		data []byte
		want PacketKind
	}{
		{"stun_request", stunReq, PacketSTUN},
		{"stun_response_disambiguation", stunResp, PacketSTUN},
		{"stun_with_attributes", stunWithAttr, PacketSTUN},
		{"stun_bad_length", stunBadLen, PacketUnknown},
		{"stun_unaligned_length", stunUnaligned, PacketUnknown},
		{"wireguard_initiation", wgInit, PacketWireGuard},
		{"wireguard_transport", wgData, PacketWireGuard},
		{"relay_data", relay, PacketRelayData},
		{"punch_ping", ping, PacketPunchPing},
		{"punch_pong", pong, PacketPunchPong},
		{"echo_req", []byte{CustomMagic, FrameEchoReq}, PacketEchoReq},
		{"echo_resp", []byte{CustomMagic, FrameEchoResp}, PacketEchoResp},
		{"short_unknown", []byte{0x01}, PacketUnknown},
		{"random_unknown", []byte{0x99, 0x88, 0x77, 0x66}, PacketUnknown},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := ClassifyPacket(tc.data); got != tc.want {
				t.Fatalf("ClassifyPacket(%s) = %v, want %v", tc.name, got, tc.want)
			}
		})
	}
}

func TestRelayFrameRoundTrip(t *testing.T) {
	payload := []byte{0x04, 0x00, 0x00, 0x00, 0xde, 0xad, 0xbe, 0xef}
	orig := RelayFrame{
		SessionToken: 0x1122334455667788,
		TargetPeerID: 0x0102030405060708,
		Payload:      payload,
	}

	raw := EncodeRelayFrame(orig)
	got, err := DecodeRelayFrame(raw)
	if err != nil {
		t.Fatalf("DecodeRelayFrame failed: %v", err)
	}
	if got.SessionToken != orig.SessionToken || got.TargetPeerID != orig.TargetPeerID {
		t.Fatalf("header mismatch: got %+v, want %+v", got, orig)
	}
	if !bytes.Equal(got.Payload, orig.Payload) {
		t.Fatalf("payload mismatch: got %x, want %x", got.Payload, orig.Payload)
	}
}

func TestPunchFrameRoundTrip(t *testing.T) {
	orig := PunchFrame{
		IsPong:    true,
		Nonce:     987654321,
		SenderID:  12345,
		Timestamp: 1733610000000,
	}

	raw := EncodePunchFrame(orig)
	got, err := DecodePunchFrame(raw)
	if err != nil {
		t.Fatalf("DecodePunchFrame failed: %v", err)
	}
	if got != orig {
		t.Fatalf("punch mismatch: got %+v, want %+v", got, orig)
	}
}
