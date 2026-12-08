//go:build !linux

package server

import (
	"errors"
	"net"
)

func enableUDPPathInfo(_ *net.UDPConn) error {
	return errors.New("UDP packet info is unsupported")
}

func readUDPPacket(conn *net.UDPConn, b, _ []byte) (int, *net.UDPAddr, udpPacketPath, error) {
	n, src, err := conn.ReadFromUDP(b)
	return n, src, udpPacketPath{}, err
}

func writeUDPPacket(conn *net.UDPConn, b []byte, dst *net.UDPAddr, _ udpPacketPath) (int, error) {
	return conn.WriteToUDP(b, dst)
}
