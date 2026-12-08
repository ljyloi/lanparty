package agent_test

import (
	"context"
	"net/url"
	"testing"
	"time"

	"github.com/ljyloi/lanparty/internal/agent"
	"github.com/ljyloi/lanparty/internal/server"
)

func TestCheckNetworkDiscoversRelayAndMeasuresIPv4(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	serverCfg := server.DefaultConfig()
	serverCfg.HTTPAddr = "127.0.0.1:0"
	serverCfg.UDPAddr = "0.0.0.0:0"
	serverCfg.GroupSecret = "test-group-secret"
	httpAddr, _, _, err := server.New(serverCfg).Start(ctx)
	if err != nil {
		t.Fatal(err)
	}

	cfg := agent.DefaultConfig()
	cfg.ServerURL = (&url.URL{Scheme: "ws", Host: httpAddr, Path: "/ws"}).String()
	report, err := agent.CheckNetwork(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	if m := report.IPv4; m.Err != nil || m.Local != m.Observed || !m.Local.IsValid() || m.RTT <= 0 {
		t.Fatalf("unexpected IPv4 measurement: %+v", m)
	}
	if m := report.IPv6; m.Err == nil || m.Observed.IsValid() {
		t.Fatalf("no IPv6 endpoint should be available for the IPv4 relay: %+v", m)
	}
}
