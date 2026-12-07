//go:build !windows

package tunnel

import "log"

// AdapterConfig holds virtual adapter tuning parameters.
type AdapterConfig struct {
	Name       string
	VirtualIP  string
	SubnetCIDR string
	MTU        int
	Metric     int
}

// ConfigureAdapter configures the TUN interface on non-Windows platforms.
func ConfigureAdapter(cfg AdapterConfig) error {
	log.Printf("[netcfg/unix] TODO configure adapter=%s ip=%s mtu=%d", cfg.Name, cfg.VirtualIP, cfg.MTU)
	return nil
}

// CleanupAdapter tears down the TUN interface on exit.
func CleanupAdapter(name string) error {
	log.Printf("[netcfg/unix] TODO cleanup adapter=%s", name)
	return nil
}
