package agent

import (
	"context"
	"fmt"
	"time"

	"github.com/ljyloi/lanparty/internal/agent/netstack"
	"github.com/ljyloi/lanparty/internal/agent/signaling"
)

// NetworkReport captures both address families' measurements to the same relay.
type NetworkReport struct {
	Relay string
	IPv4  netstack.UDPMeasurement
	IPv6  netstack.UDPMeasurement
}

// CheckNetwork measures UDP connectivity before creating or joining a room.
func CheckNetwork(ctx context.Context, cfg Config) (NetworkReport, error) {
	relay, err := resolveProbeTarget(ctx, cfg)
	if err != nil {
		return NetworkReport{}, fmt.Errorf("find UDP relay: %w", err)
	}

	v6 := make(chan netstack.UDPMeasurement, 1)
	go func() {
		v6 <- netstack.MeasureRelayUDP(ctx, "udp6", relay)
	}()
	report := NetworkReport{
		Relay: relay,
		IPv4:  netstack.MeasureRelayUDP(ctx, "udp4", relay),
		IPv6:  <-v6,
	}
	if err := ctx.Err(); err != nil {
		return NetworkReport{}, err
	}
	return report, nil
}

func resolveProbeTarget(ctx context.Context, cfg Config) (string, error) {
	if cfg.RelayAddr != "" {
		return cfg.RelayAddr, nil
	}
	ctx, cancel := context.WithTimeout(ctx, 1500*time.Millisecond)
	defer cancel()
	return signaling.RelayAddr(ctx, cfg.ServerURL)
}
