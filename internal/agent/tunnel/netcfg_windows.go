//go:build windows

package tunnel

import "log"

// AdapterConfig holds Windows Wintun adapter tuning parameters needed for LAN games.
type AdapterConfig struct {
	Name       string
	VirtualIP  string
	SubnetCIDR string
	MTU        int
	Metric     int // Set to 1 (without default gateway) so Civ VI / LAN games pick this adapter
}

// ConfigureAdapter applies IP, MTU (1280), Interface Metric=1, Private network profile,
// and targeted broadcast/multicast routes (255.255.255.255/32, 224.0.2.60/32).
//
// TODO(Phase 1/3): Implement via golang.org/x/sys/windows + iphlpapi / WinIPCfg +
// COM INetworkListManager (or netsh/PowerShell fallback) with automatic cleanup on exit.
func ConfigureAdapter(cfg AdapterConfig) error {
	log.Printf("[netcfg/windows] TODO configure adapter=%s ip=%s mtu=%d metric=%d",
		cfg.Name, cfg.VirtualIP, cfg.MTU, cfg.Metric)
	return nil
}

// CleanupAdapter removes routes and destroys the ephemeral virtual adapter on exit.
func CleanupAdapter(name string) error {
	log.Printf("[netcfg/windows] TODO cleanup adapter=%s", name)
	return nil
}
