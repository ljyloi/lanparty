package stream

import (
	"encoding/binary"
	"errors"
	"hash/fnv"

	"github.com/ljyloi/lanparty/pkg/protocol"
)

const (
	// StreamPacketMagic identifies LANParty live stream UDP datagrams on virtual IP port 48200.
	StreamPacketMagic uint8 = 0xFD
	// StreamHeaderVersion is the wire format version for live stream UDP packets.
	StreamHeaderVersion uint8 = 1
	// StreamHeaderSize is the fixed 28-byte binary UDP header size.
	StreamHeaderSize = 28
	// MaxFragmentPayload bounds payload bytes so 28B header + 1200B payload fits inside 1280B MTU without IP fragmentation.
	MaxFragmentPayload = 1200
	// MaxPacketSize is the maximum total UDP datagram size for live stream traffic.
	MaxPacketSize = StreamHeaderSize + MaxFragmentPayload
)

// PacketSubType identifies the purpose of a live stream UDP datagram.
type PacketSubType uint8

const (
	PacketVideo          PacketSubType = 0x01
	PacketAudio          PacketSubType = 0x02
	PacketNACK           PacketSubType = 0x03
	PacketPLI            PacketSubType = 0x04
	PacketReceiverReport PacketSubType = 0x05
)

const (
	FlagKeyframe uint8 = 1 << 0
	FlagSlowMode uint8 = 1 << 3
	codecShift   uint8 = 1
	codecMask    uint8 = 0x03 << codecShift
)

var (
	ErrShortPacket     = errors.New("stream packet too short")
	ErrBadMagic        = errors.New("invalid stream packet magic")
	ErrPayloadTooLarge = errors.New("stream packet payload exceeds max fragment size")
	ErrPayloadMismatch = errors.New("stream packet payload length mismatch")
)

// PacketHeader is the fixed 28-byte UDP framing header for live stream media and control packets.
type PacketHeader struct {
	SubType     PacketSubType
	Flags       uint8
	StreamHash  uint32
	Seq         uint32
	FrameID     uint32
	TimestampUs uint32
	FragIdx     uint16
	FragCnt     uint16
	PayloadLen  uint16
	Meta        uint16 // optional compact metadata (e.g. width/height hint or flags)
}

// Codec returns the StreamCodec encoded in the header flags.
func (h PacketHeader) Codec() protocol.StreamCodec {
	id := (h.Flags & codecMask) >> codecShift
	return protocol.StreamCodecFromID(id)
}

// AudioCodec returns the StreamAudioCodec encoded in PacketAudio header flags.
// Legacy v0.6-v0.8.2 audio packets set Flags = FlagKeyframe (bits 1..2 == 0), mapping cleanly to ADPCM.
func (h PacketHeader) AudioCodec() protocol.StreamAudioCodec {
	id := (h.Flags & codecMask) >> codecShift
	return protocol.StreamAudioCodecFromID(id)
}

// IsKeyframe reports whether FlagKeyframe is set.
func (h PacketHeader) IsKeyframe() bool {
	return h.Flags&FlagKeyframe != 0
}

// MakeHeaderFlags packs keyframe bit, codec ID, and slow-mode flag into the header Flags byte.
func MakeHeaderFlags(codec protocol.StreamCodec, keyframe bool, slowMode bool) uint8 {
	var f uint8
	if keyframe {
		f |= FlagKeyframe
	}
	f |= (protocol.StreamCodecID(codec) & 0x03) << codecShift
	if slowMode {
		f |= FlagSlowMode
	}
	return f
}

// MakeAudioHeaderFlags packs FlagKeyframe (so game audio survives video slow-mode) plus the 2-bit audio codec ID.
func MakeAudioHeaderFlags(codec protocol.StreamAudioCodec) uint8 {
	return FlagKeyframe | ((protocol.StreamAudioCodecID(codec) & 0x03) << codecShift)
}

// HashStreamID computes a deterministic 32-bit FNV-1a hash of streamID for wire packet filtering.
func HashStreamID(streamID string) uint32 {
	h := fnv.New32a()
	_, _ = h.Write([]byte(streamID))
	return h.Sum32()
}

// EncodePacket encodes header + payload into dst (allocating if dst is too small) and returns the written slice.
func EncodePacket(dst []byte, hdr PacketHeader, payload []byte) ([]byte, error) {
	if len(payload) > MaxFragmentPayload {
		return nil, ErrPayloadTooLarge
	}
	total := StreamHeaderSize + len(payload)
	if cap(dst) < total {
		dst = make([]byte, total)
	} else {
		dst = dst[:total]
	}
	dst[0] = StreamPacketMagic
	dst[1] = byte(hdr.SubType)
	dst[2] = hdr.Flags
	dst[3] = StreamHeaderVersion
	binary.BigEndian.PutUint32(dst[4:8], hdr.StreamHash)
	binary.BigEndian.PutUint32(dst[8:12], hdr.Seq)
	binary.BigEndian.PutUint32(dst[12:16], hdr.FrameID)
	binary.BigEndian.PutUint32(dst[16:20], hdr.TimestampUs)
	binary.BigEndian.PutUint16(dst[20:22], hdr.FragIdx)
	binary.BigEndian.PutUint16(dst[22:24], hdr.FragCnt)
	binary.BigEndian.PutUint16(dst[24:26], uint16(len(payload)))
	binary.BigEndian.PutUint16(dst[26:28], hdr.Meta)
	copy(dst[StreamHeaderSize:], payload)
	return dst, nil
}

// DecodePacket decodes a wire UDP datagram into a PacketHeader and zero-copy payload slice referencing raw.
func DecodePacket(raw []byte) (PacketHeader, []byte, error) {
	if len(raw) < StreamHeaderSize {
		return PacketHeader{}, nil, ErrShortPacket
	}
	if raw[0] != StreamPacketMagic {
		return PacketHeader{}, nil, ErrBadMagic
	}
	payloadLen := binary.BigEndian.Uint16(raw[24:26])
	if int(payloadLen) > MaxFragmentPayload {
		return PacketHeader{}, nil, ErrPayloadTooLarge
	}
	if len(raw) < StreamHeaderSize+int(payloadLen) {
		return PacketHeader{}, nil, ErrPayloadMismatch
	}
	hdr := PacketHeader{
		SubType:     PacketSubType(raw[1]),
		Flags:       raw[2],
		StreamHash:  binary.BigEndian.Uint32(raw[4:8]),
		Seq:         binary.BigEndian.Uint32(raw[8:12]),
		FrameID:     binary.BigEndian.Uint32(raw[12:16]),
		TimestampUs: binary.BigEndian.Uint32(raw[16:20]),
		FragIdx:     binary.BigEndian.Uint16(raw[20:22]),
		FragCnt:     binary.BigEndian.Uint16(raw[22:24]),
		PayloadLen:  payloadLen,
		Meta:        binary.BigEndian.Uint16(raw[26:28]),
	}
	return hdr, raw[StreamHeaderSize : StreamHeaderSize+int(payloadLen)], nil
}

// NACKPayload carries up to 64 missing sequence numbers requested by a downstream receiver.
type NACKPayload struct {
	SenderPeerID uint64
	Seqs         []uint32
}

// EncodeNACKPayload serializes a NACKPayload into bytes.
func EncodeNACKPayload(p NACKPayload) []byte {
	n := len(p.Seqs)
	if n > 64 {
		n = 64
	}
	buf := make([]byte, 10+n*4)
	binary.BigEndian.PutUint64(buf[0:8], p.SenderPeerID)
	binary.BigEndian.PutUint16(buf[8:10], uint16(n))
	for i := 0; i < n; i++ {
		binary.BigEndian.PutUint32(buf[10+i*4:14+i*4], p.Seqs[i])
	}
	return buf
}

// DecodeNACKPayload parses a NACKPayload from packet payload bytes.
func DecodeNACKPayload(raw []byte) (NACKPayload, error) {
	if len(raw) < 10 {
		return NACKPayload{}, ErrShortPacket
	}
	sender := binary.BigEndian.Uint64(raw[0:8])
	count := int(binary.BigEndian.Uint16(raw[8:10]))
	if count > 64 || len(raw) < 10+count*4 {
		return NACKPayload{}, ErrPayloadMismatch
	}
	seqs := make([]uint32, count)
	for i := 0; i < count; i++ {
		seqs[i] = binary.BigEndian.Uint32(raw[10+i*4 : 14+i*4])
	}
	return NACKPayload{SenderPeerID: sender, Seqs: seqs}, nil
}

// PLIPayload requests an immediate IDR keyframe from the broadcaster.
type PLIPayload struct {
	SenderPeerID uint64
	LastFrameID  uint32
}

func EncodePLIPayload(p PLIPayload) []byte {
	buf := make([]byte, 12)
	binary.BigEndian.PutUint64(buf[0:8], p.SenderPeerID)
	binary.BigEndian.PutUint32(buf[8:12], p.LastFrameID)
	return buf
}

func DecodePLIPayload(raw []byte) (PLIPayload, error) {
	if len(raw) < 12 {
		return PLIPayload{}, ErrShortPacket
	}
	return PLIPayload{
		SenderPeerID: binary.BigEndian.Uint64(raw[0:8]),
		LastFrameID:  binary.BigEndian.Uint32(raw[8:12]),
	}, nil
}

// ReceiverReportPayload carries periodic (1s) telemetry from a viewer/child back to its parent.
type ReceiverReportPayload struct {
	SenderPeerID uint64
	LossPermille uint16 // 0..1000 (e.g. 30 = 3.0%)
	RTTMs        uint16
	JitterMs     uint16
	HopDepth     uint8
	Flags        uint8
	RecvKbps     uint32
	EchoTsUs     uint32
}

func EncodeReceiverReport(r ReceiverReportPayload) []byte {
	buf := make([]byte, 24)
	binary.BigEndian.PutUint64(buf[0:8], r.SenderPeerID)
	binary.BigEndian.PutUint16(buf[8:10], r.LossPermille)
	binary.BigEndian.PutUint16(buf[10:12], r.RTTMs)
	binary.BigEndian.PutUint16(buf[12:14], r.JitterMs)
	buf[14] = r.HopDepth
	buf[15] = r.Flags
	binary.BigEndian.PutUint32(buf[16:20], r.RecvKbps)
	binary.BigEndian.PutUint32(buf[20:24], r.EchoTsUs)
	return buf
}

func DecodeReceiverReport(raw []byte) (ReceiverReportPayload, error) {
	if len(raw) < 24 {
		return ReceiverReportPayload{}, ErrShortPacket
	}
	return ReceiverReportPayload{
		SenderPeerID: binary.BigEndian.Uint64(raw[0:8]),
		LossPermille: binary.BigEndian.Uint16(raw[8:10]),
		RTTMs:        binary.BigEndian.Uint16(raw[10:12]),
		JitterMs:     binary.BigEndian.Uint16(raw[12:14]),
		HopDepth:     raw[14],
		Flags:        raw[15],
		RecvKbps:     binary.BigEndian.Uint32(raw[16:20]),
		EchoTsUs:     binary.BigEndian.Uint32(raw[20:24]),
	}, nil
}
