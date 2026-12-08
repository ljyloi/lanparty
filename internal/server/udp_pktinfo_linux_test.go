//go:build linux

package server

import (
	"encoding/binary"
	"net"
	"testing"

	"golang.org/x/sys/unix"
)

func TestUDPPathControlMessageInterfaceScope(t *testing.T) {
	tests := []struct {
		name      string
		pathIP    string
		wantIndex uint32
	}{
		{name: "global IPv6 does not force interface", pathIP: "2001:db8::1"},
		{name: "link-local IPv6 keeps interface scope", pathIP: "fe80::1", wantIndex: 7},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			oob := udpPathControlMessage(
				&net.UDPAddr{IP: net.ParseIP("2001:db8::2"), Port: 3478},
				udpPacketPath{valid: true, ifindex: 7, dst: net.ParseIP(tt.pathIP)},
			)
			msgs, err := unix.ParseSocketControlMessage(oob)
			if err != nil || len(msgs) != 1 {
				t.Fatalf("parse control message: msgs=%d err=%v", len(msgs), err)
			}
			if got := binary.NativeEndian.Uint32(msgs[0].Data[16:20]); got != tt.wantIndex {
				t.Fatalf("interface index = %d, want %d", got, tt.wantIndex)
			}
		})
	}
}
