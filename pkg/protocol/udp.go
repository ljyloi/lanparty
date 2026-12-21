package protocol

import (
	"encoding/binary"
	"errors"
	"fmt"
)

// PacketKind categorizes packets received on a multiplexed UDP socket.
type PacketKind uint8

const (
	PacketUnknown PacketKind = iota
	PacketWireGuard
	PacketSTUN
	PacketEchoReq
	PacketEchoResp
	PacketPunchPing
	PacketPunchPong
	PacketRelayData
	PacketVoiceData
	PacketVoicePing
	PacketVoicePong
)

const (
	// CustomMagic is the leading byte for all LANParty custom UDP frames
	// (echo/probe, hole-punch ping/pong, encrypted relay wrapper, and voice frames).
	CustomMagic byte = 0xFE

	// Sub-type bytes following CustomMagic.
	FrameEchoReq   byte = 0x01
	FrameEchoResp  byte = 0x02
	FramePunchPing byte = 0x03
	FramePunchPong byte = 0x04
	FrameRelayData byte = 0x10
	FrameVoiceData byte = 0x20
	FrameVoicePing byte = 0x21
	FrameVoicePong byte = 0x22

	// STUNMagicCookie is RFC 5389 fixed magic cookie at bytes [4:8].
	STUNMagicCookie uint32 = 0x2112A442

	// RelayHeaderSize = Magic(1) + SubType(1) + SessionToken(8) + TargetPeerID(8) = 18 bytes.
	RelayHeaderSize = 18

	// VoiceHeaderSize = Magic(1) + SubType(1) + SessionToken(8) + ChannelID(8) + SenderPeerID(8)
	// + Epoch(2) + Seq(2) + Timestamp(4) + Flags(2) = 36 bytes.
	VoiceHeaderSize = 36

	// VoicePingFrameSize = Magic(1) + SubType(1) + SessionToken(8) + ChannelID(8) + SenderPeerID(8)
	// + Nonce(8) + Timestamp(8) = 42 bytes.
	VoicePingFrameSize = 42

	// VoicePingChallengeSize adds an 8-byte return-routability Challenge cookie (50 bytes total).
	VoicePingChallengeSize = 50
)

// Voice frame flag bits.
const (
	VoiceFlagSpeaking uint16 = 1 << 0
	VoiceFlagDTX      uint16 = 1 << 1
	VoiceFlagStereo   uint16 = 1 << 2
	VoiceFlagFEC      uint16 = 1 << 3
	// Bits 4..7 encode the codec ID (0..15).
	VoiceCodecShift uint16 = 4
	VoiceCodecMask  uint16 = 0x00F0
)

// VoiceCodec identifies the audio codec carried inside an encrypted VoiceFrame payload.
type VoiceCodec uint8

const (
	VoiceCodecOpus     VoiceCodec = 1
	VoiceCodecADPCM24k VoiceCodec = 2
	VoiceCodecPCM16    VoiceCodec = 3
)

// CodecFromVoiceFlags extracts the VoiceCodec encoded in VoiceFrame.Flags.
func CodecFromVoiceFlags(flags uint16) VoiceCodec {
	return VoiceCodec((flags & VoiceCodecMask) >> VoiceCodecShift)
}

// WithVoiceCodec merges a VoiceCodec into a VoiceFrame.Flags bitmask.
func WithVoiceCodec(flags uint16, codec VoiceCodec) uint16 {
	return (flags &^ VoiceCodecMask) | ((uint16(codec) << VoiceCodecShift) & VoiceCodecMask)
}

var (
	ErrPacketTooShort = errors.New("packet too short")
	ErrInvalidMagic   = errors.New("invalid custom frame magic")
	ErrInvalidSubType = errors.New("invalid custom frame subtype")
)

// ClassifyPacket inspects a UDP datagram to route it safely on a multiplexed socket.
//
// Important protocol disambiguation:
//   - WireGuard messages start with type [1..4] followed by 3 reserved zero bytes ([1..4, 0, 0, 0]).
//   - STUN Binding Response starts with 0x01 0x01 (same first byte as WG Handshake Initiation!),
//     so STUN is identified by its RFC 5389 Magic Cookie (0x2112A442 at bytes 4..7) and top two zero bits.
//   - Custom LANParty frames always start with CustomMagic (0xFE).
func ClassifyPacket(b []byte) PacketKind {
	if len(b) < 2 {
		return PacketUnknown
	}

	// 1. Custom LANParty control / relay / voice frames.
	if b[0] == CustomMagic {
		switch b[1] {
		case FrameEchoReq:
			return PacketEchoReq
		case FrameEchoResp:
			return PacketEchoResp
		case FramePunchPing:
			return PacketPunchPing
		case FramePunchPong:
			return PacketPunchPong
		case FrameRelayData:
			return PacketRelayData
		case FrameVoiceData:
			return PacketVoiceData
		case FrameVoicePing:
			return PacketVoicePing
		case FrameVoicePong:
			return PacketVoicePong
		default:
			return PacketUnknown
		}
	}

	// 2. RFC 5389 STUN frames: top 2 bits of byte 0 are 00, length >= 20, magic cookie matches,
	// and the 16-bit STUN body length is 4-byte aligned and matches len(b)-20.
	if len(b) >= 20 && (b[0]&0xC0) == 0x00 && binary.BigEndian.Uint32(b[4:8]) == STUNMagicCookie {
		stunLen := int(binary.BigEndian.Uint16(b[2:4]))
		if stunLen%4 == 0 && 20+stunLen == len(b) {
			return PacketSTUN
		}
	}

	// 3. WireGuard frames: type in [1..4] and reserved bytes [1..3] are all zero.
	// Minimum WireGuard packet is 32 bytes (keepalive transport data is 32 bytes).
	if len(b) >= 32 && b[0] >= 1 && b[0] <= 4 && b[1] == 0 && b[2] == 0 && b[3] == 0 {
		return PacketWireGuard
	}

	return PacketUnknown
}

// RelayFrame wraps an opaque WireGuard ciphertext payload for relay forwarding.
// The relay server authenticates SessionToken and routes Payload to TargetPeerID
// without being able to decrypt the inner WireGuard datagram.
type RelayFrame struct {
	SessionToken uint64
	TargetPeerID uint64
	Payload      []byte
}

// EncodeRelayFrame encodes a RelayFrame into a newly allocated byte slice.
func EncodeRelayFrame(f RelayFrame) []byte {
	out := make([]byte, RelayHeaderSize+len(f.Payload))
	out[0] = CustomMagic
	out[1] = FrameRelayData
	binary.BigEndian.PutUint64(out[2:10], f.SessionToken)
	binary.BigEndian.PutUint64(out[10:18], f.TargetPeerID)
	copy(out[RelayHeaderSize:], f.Payload)
	return out
}

// DecodeRelayFrame parses a RelayFrame from raw UDP bytes.
// The returned Payload aliases b[RelayHeaderSize:].
func DecodeRelayFrame(b []byte) (RelayFrame, error) {
	if len(b) < RelayHeaderSize {
		return RelayFrame{}, fmt.Errorf("%w: got %d, want >= %d", ErrPacketTooShort, len(b), RelayHeaderSize)
	}
	if b[0] != CustomMagic {
		return RelayFrame{}, ErrInvalidMagic
	}
	if b[1] != FrameRelayData {
		return RelayFrame{}, ErrInvalidSubType
	}
	return RelayFrame{
		SessionToken: binary.BigEndian.Uint64(b[2:10]),
		TargetPeerID: binary.BigEndian.Uint64(b[10:18]),
		Payload:      b[RelayHeaderSize:],
	}, nil
}

// PunchFrame is a lightweight probe exchanged directly between peers during hole punching
// and periodic path-quality RTT measurement.
type PunchFrame struct {
	IsPong    bool
	Nonce     uint64
	SenderID  uint64
	Timestamp int64
}

const PunchFrameSize = 2 + 8 + 8 + 8

// EncodePunchFrame encodes a PunchPing or PunchPong frame.
func EncodePunchFrame(f PunchFrame) []byte {
	out := make([]byte, PunchFrameSize)
	out[0] = CustomMagic
	if f.IsPong {
		out[1] = FramePunchPong
	} else {
		out[1] = FramePunchPing
	}
	binary.BigEndian.PutUint64(out[2:10], f.Nonce)
	binary.BigEndian.PutUint64(out[10:18], f.SenderID)
	binary.BigEndian.PutUint64(out[18:26], uint64(f.Timestamp))
	return out
}

// DecodePunchFrame decodes a PunchPing or PunchPong frame.
func DecodePunchFrame(b []byte) (PunchFrame, error) {
	if len(b) < PunchFrameSize {
		return PunchFrame{}, fmt.Errorf("%w: got %d, want >= %d", ErrPacketTooShort, len(b), PunchFrameSize)
	}
	if b[0] != CustomMagic {
		return PunchFrame{}, ErrInvalidMagic
	}
	var isPong bool
	switch b[1] {
	case FramePunchPing:
		isPong = false
	case FramePunchPong:
		isPong = true
	default:
		return PunchFrame{}, ErrInvalidSubType
	}
	return PunchFrame{
		IsPong:    isPong,
		Nonce:     binary.BigEndian.Uint64(b[2:10]),
		SenderID:  binary.BigEndian.Uint64(b[10:18]),
		Timestamp: int64(binary.BigEndian.Uint64(b[18:26])),
	}, nil
}

// VoiceFrame carries an end-to-end encrypted audio packet routed either via Host SFU
// (inside the virtual LAN) or via VPS SFU (directly over the multiplexed UDP relay port).
type VoiceFrame struct {
	SessionToken uint64
	ChannelID    uint64
	SenderPeerID uint64
	Epoch        uint16
	Seq          uint16
	Timestamp    uint32
	Flags        uint16
	Payload      []byte
}

// EncodeVoiceFrame encodes a VoiceFrame into a newly allocated byte slice.
func EncodeVoiceFrame(f VoiceFrame) []byte {
	out := make([]byte, VoiceHeaderSize+len(f.Payload))
	EncodeVoiceFrameInto(out, f)
	return out
}

// EncodeVoiceFrameInto writes a VoiceFrame into dst (must have len >= VoiceHeaderSize+len(f.Payload)).
// Returns 0 without writing if dst is too small.
func EncodeVoiceFrameInto(dst []byte, f VoiceFrame) int {
	need := VoiceHeaderSize + len(f.Payload)
	if len(dst) < need {
		return 0
	}
	dst[0] = CustomMagic
	dst[1] = FrameVoiceData
	binary.BigEndian.PutUint64(dst[2:10], f.SessionToken)
	binary.BigEndian.PutUint64(dst[10:18], f.ChannelID)
	binary.BigEndian.PutUint64(dst[18:26], f.SenderPeerID)
	binary.BigEndian.PutUint16(dst[26:28], f.Epoch)
	binary.BigEndian.PutUint16(dst[28:30], f.Seq)
	binary.BigEndian.PutUint32(dst[30:34], f.Timestamp)
	binary.BigEndian.PutUint16(dst[34:36], f.Flags)
	copy(dst[VoiceHeaderSize:], f.Payload)
	return need
}

// DecodeVoiceFrame parses a VoiceFrame from raw UDP bytes.
// The returned Payload aliases b[VoiceHeaderSize:].
func DecodeVoiceFrame(b []byte) (VoiceFrame, error) {
	if len(b) < VoiceHeaderSize {
		return VoiceFrame{}, fmt.Errorf("%w: got %d, want >= %d", ErrPacketTooShort, len(b), VoiceHeaderSize)
	}
	if b[0] != CustomMagic {
		return VoiceFrame{}, ErrInvalidMagic
	}
	if b[1] != FrameVoiceData {
		return VoiceFrame{}, ErrInvalidSubType
	}
	return VoiceFrame{
		SessionToken: binary.BigEndian.Uint64(b[2:10]),
		ChannelID:    binary.BigEndian.Uint64(b[10:18]),
		SenderPeerID: binary.BigEndian.Uint64(b[18:26]),
		Epoch:        binary.BigEndian.Uint16(b[26:28]),
		Seq:          binary.BigEndian.Uint16(b[28:30]),
		Timestamp:    binary.BigEndian.Uint32(b[30:34]),
		Flags:        binary.BigEndian.Uint16(b[34:36]),
		Payload:      b[VoiceHeaderSize:],
	}, nil
}

// VoicePingFrame is a lightweight heartbeat/RTT probe exchanged with the active voice SFU
// (Host SFU or VPS SFU) to detect host disconnect within ~1.5s, measure voice RTT,
// and prove UDP source return-routability via an optional 64-bit Challenge cookie.
type VoicePingFrame struct {
	IsPong       bool
	SessionToken uint64
	ChannelID    uint64
	SenderPeerID uint64
	Nonce        uint64
	Timestamp    int64
	Challenge    uint64
}

// EncodeVoicePingFrame encodes a VoicePing or VoicePong frame.
func EncodeVoicePingFrame(f VoicePingFrame) []byte {
	size := VoicePingFrameSize
	if f.Challenge != 0 {
		size = VoicePingChallengeSize
	}
	out := make([]byte, size)
	out[0] = CustomMagic
	if f.IsPong {
		out[1] = FrameVoicePong
	} else {
		out[1] = FrameVoicePing
	}
	binary.BigEndian.PutUint64(out[2:10], f.SessionToken)
	binary.BigEndian.PutUint64(out[10:18], f.ChannelID)
	binary.BigEndian.PutUint64(out[18:26], f.SenderPeerID)
	binary.BigEndian.PutUint64(out[26:34], f.Nonce)
	binary.BigEndian.PutUint64(out[34:42], uint64(f.Timestamp))
	if f.Challenge != 0 {
		binary.BigEndian.PutUint64(out[42:50], f.Challenge)
	}
	return out
}

// DecodeVoicePingFrame decodes a VoicePing or VoicePong frame.
func DecodeVoicePingFrame(b []byte) (VoicePingFrame, error) {
	if len(b) < VoicePingFrameSize {
		return VoicePingFrame{}, fmt.Errorf("%w: got %d, want >= %d", ErrPacketTooShort, len(b), VoicePingFrameSize)
	}
	if b[0] != CustomMagic {
		return VoicePingFrame{}, ErrInvalidMagic
	}
	var isPong bool
	switch b[1] {
	case FrameVoicePing:
		isPong = false
	case FrameVoicePong:
		isPong = true
	default:
		return VoicePingFrame{}, ErrInvalidSubType
	}
	var challenge uint64
	if len(b) >= VoicePingChallengeSize {
		challenge = binary.BigEndian.Uint64(b[42:50])
	}
	return VoicePingFrame{
		IsPong:       isPong,
		SessionToken: binary.BigEndian.Uint64(b[2:10]),
		ChannelID:    binary.BigEndian.Uint64(b[10:18]),
		SenderPeerID: binary.BigEndian.Uint64(b[18:26]),
		Nonce:        binary.BigEndian.Uint64(b[26:34]),
		Timestamp:    int64(binary.BigEndian.Uint64(b[34:42])),
		Challenge:    challenge,
	}, nil
}
