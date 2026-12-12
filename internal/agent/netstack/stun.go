package netstack

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"net"
	"net/netip"
	"time"

	"github.com/ljyloi/lanparty/pkg/protocol"
)

const (
	stunBindingRequest  uint16 = 0x0001
	stunBindingResponse uint16 = 0x0101
	stunAttrMappedAddr  uint16 = 0x0001
	stunAttrXorMapped   uint16 = 0x0020
	stunHeaderSize             = 20
)

// defaultFallbackSTUNServers are reliable domestic and global public STUN endpoints
// used solely as a secondary observation point for IPv4 NAT classification when the
// signaling server's Echo2 port (UDP 3479) is absent or blocked by firewall.
var defaultFallbackSTUNServers = []string{
	"stun.miwifi.com:3478",
	"stun.chat.bilibili.com:3478",
	"stun.cloudflare.com:3478",
	"stun.l.google.com:19302",
}

// buildSTUNBindingRequest constructs a minimal 20-byte RFC 5389 STUN Binding Request
// and returns the packet bytes together with its 12-byte transaction ID.
func buildSTUNBindingRequest() ([]byte, [12]byte) {
	var txID [12]byte
	_, _ = rand.Read(txID[:])
	pkt := make([]byte, stunHeaderSize)
	binary.BigEndian.PutUint16(pkt[0:2], stunBindingRequest)
	binary.BigEndian.PutUint16(pkt[2:4], 0)
	binary.BigEndian.PutUint32(pkt[4:8], protocol.STUNMagicCookie)
	copy(pkt[8:20], txID[:])
	return pkt, txID
}

// parseSTUNBindingResponse extracts the reflexive IPv4/IPv6 AddrPort from an RFC 5389
// STUN Binding Success Response matching expectedTxID (if non-nil).
func parseSTUNBindingResponse(pkt []byte, expectedTxID []byte) (netip.AddrPort, error) {
	if len(pkt) < stunHeaderSize {
		return netip.AddrPort{}, errors.New("stun packet too short")
	}
	if binary.BigEndian.Uint16(pkt[0:2]) != stunBindingResponse {
		return netip.AddrPort{}, errors.New("not a stun binding response")
	}
	msgLen := int(binary.BigEndian.Uint16(pkt[2:4]))
	if binary.BigEndian.Uint32(pkt[4:8]) != protocol.STUNMagicCookie {
		return netip.AddrPort{}, errors.New("invalid stun magic cookie")
	}
	if len(pkt) < stunHeaderSize+msgLen {
		return netip.AddrPort{}, errors.New("truncated stun body")
	}
	if len(expectedTxID) == 12 && !bytes.Equal(pkt[8:20], expectedTxID) {
		return netip.AddrPort{}, errors.New("stun transaction id mismatch")
	}

	var mappedFallback netip.AddrPort
	off := stunHeaderSize
	end := stunHeaderSize + msgLen
	for off+4 <= end {
		attrType := binary.BigEndian.Uint16(pkt[off : off+2])
		attrLen := int(binary.BigEndian.Uint16(pkt[off+2 : off+4]))
		off += 4
		if off+attrLen > end {
			break
		}
		val := pkt[off : off+attrLen]
		switch attrType {
		case stunAttrXorMapped:
			if ap, ok := decodeSTUNAddrAttr(val, true, pkt[4:20]); ok {
				return ap, nil
			}
		case stunAttrMappedAddr:
			if !mappedFallback.IsValid() {
				if ap, ok := decodeSTUNAddrAttr(val, false, pkt[4:20]); ok {
					mappedFallback = ap
				}
			}
		}
		// STUN attributes are padded to 4-byte boundaries.
		if pad := attrLen % 4; pad != 0 {
			off += attrLen + (4 - pad)
		} else {
			off += attrLen
		}
	}
	if mappedFallback.IsValid() {
		return mappedFallback, nil
	}
	return netip.AddrPort{}, errors.New("no mapped address in stun response")
}

func decodeSTUNAddrAttr(val []byte, xor bool, cookieAndTxID []byte) (netip.AddrPort, bool) {
	if len(val) < 8 {
		return netip.AddrPort{}, false
	}
	family := val[1]
	port := binary.BigEndian.Uint16(val[2:4])
	if xor {
		port ^= uint16(protocol.STUNMagicCookie >> 16)
	}
	if port == 0 {
		return netip.AddrPort{}, false
	}
	switch family {
	case 0x01: // IPv4
		var ip [4]byte
		copy(ip[:], val[4:8])
		if xor {
			for i := 0; i < 4; i++ {
				ip[i] ^= cookieAndTxID[i]
			}
		}
		return netip.AddrPortFrom(netip.AddrFrom4(ip), port), true
	case 0x02: // IPv6
		if len(val) < 20 {
			return netip.AddrPort{}, false
		}
		var ip [16]byte
		copy(ip[:], val[4:20])
		if xor {
			for i := 0; i < 16; i++ {
				ip[i] ^= cookieAndTxID[i]
			}
		}
		return netip.AddrPortFrom(netip.AddrFrom16(ip), port), true
	default:
		return netip.AddrPort{}, false
	}
}

// probeSTUNOnConn sends a single RFC 5389 STUN Binding Request from an existing udp4 socket
// to resolve our reflexive public IPv4:port as seen by a distinct internet endpoint.
func probeSTUNOnConn(ctx context.Context, conn *net.UDPConn, server string, skipIP net.IP, uplink PhysicalUplink) (netip.AddrPort, net.IP, error) {
	target, err := resolveUDPAddrForUplink(ctx, "udp4", server, uplink)
	if err != nil {
		return netip.AddrPort{}, nil, err
	}
	if target.IP == nil || (skipIP != nil && target.IP.Equal(skipIP)) {
		return netip.AddrPort{}, nil, errors.New("invalid or duplicate stun target")
	}

	probeCtx, cancel := context.WithTimeout(ctx, 700*time.Millisecond)
	defer cancel()
	deadline, _ := probeCtx.Deadline()
	_ = conn.SetDeadline(deadline)
	stop := context.AfterFunc(probeCtx, func() { _ = conn.SetDeadline(time.Now()) })
	defer stop()

	req, txID := buildSTUNBindingRequest()
	if _, err := conn.WriteToUDP(req, target); err != nil {
		return netip.AddrPort{}, nil, err
	}

	var buf [512]byte
	for {
		n, _, err := conn.ReadFromUDP(buf[:])
		if err != nil {
			return netip.AddrPort{}, nil, err
		}
		if protocol.ClassifyPacket(buf[:n]) != protocol.PacketSTUN {
			continue
		}
		ap, err := parseSTUNBindingResponse(buf[:n], txID[:])
		if err != nil || !ap.Addr().Is4() {
			continue
		}
		return ap, target.IP, nil
	}
}

// probeFallbackSTUNOnConn tries each fallback STUN server on conn until one replies with a valid IPv4 mapping.
func probeFallbackSTUNOnConn(ctx context.Context, conn *net.UDPConn, skipIP net.IP, uplink PhysicalUplink) (netip.AddrPort, bool) {
	for _, srv := range defaultFallbackSTUNServers {
		if ctx.Err() != nil {
			return netip.AddrPort{}, false
		}
		if ap, _, err := probeSTUNOnConn(ctx, conn, srv, skipIP, uplink); err == nil && ap.IsValid() && ap.Addr().Is4() {
			return ap, true
		}
	}
	return netip.AddrPort{}, false
}
