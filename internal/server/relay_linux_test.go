//go:build linux

package server

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/ljyloi/lanparty/pkg/protocol"
)

func TestEchoReplyUsesReceivingIPv4Address(t *testing.T) {
	listener, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4zero, Port: 0})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	serveDone := make(chan error, 1)
	go func() {
		serveDone <- NewRelayServer("").Serve(ctx, listener)
	}()

	port := listener.LocalAddr().(*net.UDPAddr).Port
	target := &net.UDPAddr{IP: net.ParseIP("127.0.0.2"), Port: port}
	probe, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.ParseIP("127.0.0.1"), Port: 0})
	if err != nil {
		t.Skipf("IPv4 loopback aliases unavailable: %v", err)
	}
	defer probe.Close()
	if err := probe.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatal(err)
	}
	if _, err := probe.WriteToUDP([]byte{protocol.CustomMagic, protocol.FrameEchoReq}, target); err != nil {
		t.Skipf("IPv4 loopback alias 127.0.0.2 unavailable: %v", err)
	}

	var reply [256]byte
	n, replySrc, err := probe.ReadFromUDP(reply[:])
	if err != nil {
		t.Fatalf("read echo reply: %v", err)
	}
	if !replySrc.IP.Equal(target.IP) || replySrc.Port != target.Port {
		t.Fatalf("echo reply source = %v, want %v", replySrc, target)
	}
	if protocol.ClassifyPacket(reply[:n]) != protocol.PacketEchoResp {
		t.Fatalf("reply type = %v, want echo response", protocol.ClassifyPacket(reply[:n]))
	}

	cancel()
	if err := <-serveDone; err != nil {
		t.Fatal(err)
	}
}
