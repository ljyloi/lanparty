//go:build windows

package tunnel

import (
	"fmt"
	"log"
	"net"
	"os/exec"
)

// AdapterConfig holds Windows Wintun adapter tuning parameters needed for LAN games.
type AdapterConfig struct {
	Name       string
	VirtualIP  string
	SubnetCIDR string
	MTU        int
	Metric     int // Set to 1 (without default gateway) so Civ VI / LAN games pick this adapter
}

// ConfigureAdapter applies IPv4 address, subnet mask, MTU (1280), and Interface Metric=1
// to the newly created Wintun adapter.
//
// Phase 3 will additionally switch the Windows NLA network category to Private and
// add targeted broadcast/multicast routes (255.255.255.255/32, 224.0.2.60/32).
func ConfigureAdapter(cfg AdapterConfig) error {
	mask := "255.255.255.0"
	if _, ipNet, err := net.ParseCIDR(cfg.SubnetCIDR); err == nil && len(ipNet.Mask) == 4 {
		mask = fmt.Sprintf("%d.%d.%d.%d", ipNet.Mask[0], ipNet.Mask[1], ipNet.Mask[2], ipNet.Mask[3])
	}

	if err := runNetsh("interface", "ip", "set", "address",
		fmt.Sprintf("name=%s", cfg.Name), "static", cfg.VirtualIP, mask); err != nil {
		return fmt.Errorf("set adapter IP: %w", err)
	}

	if cfg.MTU > 0 {
		if err := runNetsh("interface", "ipv4", "set", "subinterface",
			cfg.Name, fmt.Sprintf("mtu=%d", cfg.MTU), "store=active"); err != nil {
			log.Printf("[netcfg/windows] warning: set MTU failed: %v", err)
		}
	}

	if cfg.Metric > 0 {
		if err := runNetsh("interface", "ip", "set", "interface",
			cfg.Name, fmt.Sprintf("metric=%d", cfg.Metric)); err != nil {
			log.Printf("[netcfg/windows] warning: set Metric failed: %v", err)
		}
	}

	log.Printf("[netcfg/windows] configured adapter=%s ip=%s mask=%s mtu=%d metric=%d",
		cfg.Name, cfg.VirtualIP, mask, cfg.MTU, cfg.Metric)
	return nil
}

// CleanupAdapter logs cleanup; closing the Wintun handle automatically removes the adapter.
func CleanupAdapter(name string) error {
	log.Printf("[netcfg/windows] adapter %s closed", name)
	return nil
}

func runNetsh(args ...string) error {
	cmd := exec.Command("netsh", args...)
	out, err := cmd.CombinedOutput()
	if err != nil {
		return fmt.Errorf("netsh %v failed: %w (%s)", args, err, string(out))
	}
	return nil
}
