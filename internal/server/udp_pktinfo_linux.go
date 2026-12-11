//go:build linux

package server

import (
	"encoding/binary"
	"fmt"
	"net"
	"unsafe"

	"golang.org/x/sys/unix"
)

func enableUDPPathInfo(conn *net.UDPConn) error {
	rawConn, err := conn.SyscallConn()
	if err != nil {
		return err
	}
	var v4Err, v6Err error
	ctrlErr := rawConn.Control(func(fd uintptr) {
		v4Err = unix.SetsockoptInt(int(fd), unix.IPPROTO_IP, unix.IP_PKTINFO, 1)
		v6Err = unix.SetsockoptInt(int(fd), unix.IPPROTO_IPV6, unix.IPV6_RECVPKTINFO, 1)
	})
	if ctrlErr != nil {
		return ctrlErr
	}
	if v4Err != nil && v6Err != nil {
		return fmt.Errorf("enable UDP packet info: IPv4: %v; IPv6: %v", v4Err, v6Err)
	}
	return nil
}

func readUDPPacket(conn *net.UDPConn, b, oob []byte) (int, *net.UDPAddr, udpPacketPath, error) {
	n, oobn, flags, src, err := conn.ReadMsgUDP(b, oob)
	if err != nil {
		return n, src, udpPacketPath{}, err
	}
	if flags&unix.MSG_TRUNC != 0 {
		return 0, nil, udpPacketPath{}, errTruncatedUDP
	}
	return n, src, parseUDPPathInfo(oob[:oobn], src), nil
}

func writeUDPPacket(conn *net.UDPConn, b []byte, dst *net.UDPAddr, path udpPacketPath) (int, error) {
	return writeUDPPacketOOB(conn, b, dst, udpPathControlMessage(dst, path))
}

func writeUDPPacketOOB(conn *net.UDPConn, b []byte, dst *net.UDPAddr, oob []byte) (int, error) {
	if len(oob) == 0 {
		return conn.WriteToUDP(b, dst)
	}
	n, _, err := conn.WriteMsgUDP(b, oob, dst)
	return n, err
}

func udpPathControlMessage(dst *net.UDPAddr, path udpPacketPath) []byte {
	if !path.valid || len(path.dst) == 0 {
		return nil
	}
	if dst.IP.To4() != nil {
		ip := path.dst.To4()
		if ip == nil {
			return nil
		}
		// Constrain the interface only for link-local sources. Otherwise let
		// routing choose the egress interface on asymmetric routes.
		data := make([]byte, 12)
		if ip.IsLinkLocalUnicast() {
			binary.NativeEndian.PutUint32(data[0:4], path.ifindex)
		}
		copy(data[4:8], ip)
		return socketControlMessage(unix.IPPROTO_IP, unix.IP_PKTINFO, data)
	}
	ip := path.dst.To16()
	if ip == nil || ip.To4() != nil {
		return nil
	}
	data := make([]byte, 20)
	copy(data[:16], ip)
	if ip.IsLinkLocalUnicast() {
		binary.NativeEndian.PutUint32(data[16:20], path.ifindex)
	}
	return socketControlMessage(unix.IPPROTO_IPV6, unix.IPV6_PKTINFO, data)
}

func parseUDPPathInfo(oob []byte, src *net.UDPAddr) udpPacketPath {
	msgs, err := unix.ParseSocketControlMessage(oob)
	if err != nil {
		return udpPacketPath{}
	}
	wantIPv4 := src.IP.To4() != nil
	for _, msg := range msgs {
		if wantIPv4 && msg.Header.Level == unix.IPPROTO_IP && msg.Header.Type == unix.IP_PKTINFO && len(msg.Data) >= 12 {
			dst := make(net.IP, net.IPv4len)
			copy(dst, msg.Data[8:12])
			return udpPacketPath{valid: true, ifindex: binary.NativeEndian.Uint32(msg.Data[0:4]), dst: dst}
		}
		if !wantIPv4 && msg.Header.Level == unix.IPPROTO_IPV6 && msg.Header.Type == unix.IPV6_PKTINFO && len(msg.Data) >= 20 {
			dst := make(net.IP, net.IPv6len)
			copy(dst, msg.Data[:16])
			return udpPacketPath{valid: true, ifindex: binary.NativeEndian.Uint32(msg.Data[16:20]), dst: dst}
		}
	}
	return udpPacketPath{}
}

func socketControlMessage(level, typ int32, data []byte) []byte {
	b := make([]byte, unix.CmsgSpace(len(data)))
	h := (*unix.Cmsghdr)(unsafe.Pointer(&b[0]))
	h.Level = level
	h.Type = typ
	h.SetLen(unix.CmsgLen(len(data)))
	copy(b[unix.CmsgLen(0):], data)
	return b
}
