package agent

import (
	"context"
	"fmt"
	"time"

	"github.com/ljyloi/lanparty/internal/agent/netstack"
	"github.com/ljyloi/lanparty/internal/agent/signaling"
	"github.com/ljyloi/lanparty/pkg/protocol"
)

// NetworkReport captures both address families' measurements to the same relay
// along with IPv4 NAT classification when a secondary Echo port is available.
type NetworkReport struct {
	Relay            string
	Echo2            string
	IPv4             netstack.UDPMeasurement
	IPv4NATType      protocol.NATType
	IPv4PortStride   int
	IPv6             netstack.UDPMeasurement
	LocalGlobalIPv6  string
	ProxyTUNDetected bool
	ProxyTUNName     string
	ProxyTUNBypassed bool
	PhysicalV4If     string
	PhysicalV6If     string
}

// CheckNetwork measures UDP connectivity and IPv4 NAT behavior before creating or joining a room.
func CheckNetwork(ctx context.Context, cfg Config) (NetworkReport, error) {
	targets, err := resolveProbeTargets(ctx, cfg)
	if err != nil {
		return NetworkReport{}, fmt.Errorf("find UDP relay: %w", err)
	}

	var uplink netstack.PhysicalUplink
	if !netstack.IsLoopbackTarget(targets.RelayAddr) {
		uplink = netstack.DetectPhysicalUplink()
	}

	v6 := make(chan netstack.UDPMeasurement, 1)
	go func() {
		v6 <- netstack.MeasureRelayUDPWithUplink(ctx, "udp6", targets.RelayAddr, uplink)
	}()
	v4, natType, stride, v4Bypassed := netstack.MeasureIPv4NATWithUplink(ctx, targets.RelayAddr, targets.Echo2Addr, uplink)
	if natType == protocol.NATUnknown && !netstack.IsLoopbackTarget(targets.RelayAddr) {
		if stunNAT, stunStride, stunObs := netstack.ProbeLocalIPv4NATWithSTUN(ctx, uplink); stunNAT != protocol.NATUnknown {
			natType = stunNAT
			stride = stunStride
			if v4.Err != nil && stunObs.IsValid() {
				v4.Observed = stunObs
			}
		}
	}
	v6Meas := <-v6
	var localV6 string
	if v6Meas.Err != nil {
		if uplink.V6IP != nil {
			localV6 = uplink.V6IP.String()
		} else {
			localV6 = netstack.DiscoverLocalGlobalIPv6()
		}
	}
	v6BypassReady := uplink.V6ProxyTUN && uplink.V6IfIndex != 0 && uplink.V6IP != nil
	report := NetworkReport{
		Relay:            targets.RelayAddr,
		Echo2:            targets.Echo2Addr,
		IPv4:             v4,
		IPv4NATType:      natType,
		IPv4PortStride:   stride,
		IPv6:             v6Meas,
		LocalGlobalIPv6:  localV6,
		ProxyTUNDetected: uplink.HasProxyTUN(),
		ProxyTUNName:     uplink.ProxyAdapterName(),
		ProxyTUNBypassed: v4Bypassed || v6BypassReady,
		PhysicalV4If:     uplink.V4IfName,
		PhysicalV6If:     uplink.V6IfName,
	}
	if err := ctx.Err(); err != nil {
		return NetworkReport{}, err
	}
	return report, nil
}

func resolveProbeTargets(ctx context.Context, cfg Config) (signaling.ServerEndpoints, error) {
	if cfg.RelayAddr != "" {
		// Still best-effort fetch echo2_addr from server info if ServerURL is provided.
		var echo2 string
		if cfg.ServerURL != "" {
			infoCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
			if info, err := signaling.FetchServerInfo(infoCtx, cfg.ServerURL); err == nil {
				echo2 = info.Echo2Addr
			}
			cancel()
		}
		return signaling.ServerEndpoints{
			RelayAddr: cfg.RelayAddr,
			Echo2Addr: echo2,
		}, nil
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	return signaling.FetchServerInfo(ctx, cfg.ServerURL)
}
