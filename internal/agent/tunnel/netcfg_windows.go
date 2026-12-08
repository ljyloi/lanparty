//go:build windows

package tunnel

import (
	"fmt"
	"log"
	"net"
	"os/exec"
	"time"
)

// targetedBroadcastRoutes directs LAN game discovery broadcasts/multicasts to the
// virtual adapter without installing a default route or affecting normal internet traffic.
var targetedBroadcastRoutes = []string{
	"255.255.255.255/32", // Limited broadcast (Civilization VI, Stardew Valley, L4D2, etc.)
	"224.0.2.60/32",      // Minecraft LAN world discovery multicast
}

// AdapterConfig holds Windows Wintun adapter tuning parameters needed for LAN games.
type AdapterConfig struct {
	Name       string
	VirtualIP  string
	SubnetCIDR string
	MTU        int
	Metric     int // Set to 1 (without default gateway) so Civ VI / LAN games pick this adapter
}

// ConfigureAdapter applies IPv4 address, subnet mask, MTU (1280), Interface Metric=1,
// targeted broadcast/multicast routes, and switches the adapter's Windows Firewall
// profile from Public to Private asynchronously.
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

	for _, prefix := range targetedBroadcastRoutes {
		if err := runNetsh("interface", "ipv4", "add", "route",
			prefix, cfg.Name, "metric=1", "store=active"); err != nil {
			log.Printf("[netcfg/windows] warning: add route %s failed: %v", prefix, err)
		}
	}

	// Windows NLA (Network Location Awareness) takes a short moment to register the
	// new Wintun adapter profile; switch it to Private in background with brief retries
	// so inbound LAN game packets are not blocked by Windows Defender Firewall.
	go setPrivateNetworkProfile(cfg.Name)

	log.Printf("[netcfg/windows] configured adapter=%s ip=%s mask=%s mtu=%d metric=%d routes=%v",
		cfg.Name, cfg.VirtualIP, mask, cfg.MTU, cfg.Metric, targetedBroadcastRoutes)
	return nil
}

// CleanupAdapter removes temporary broadcast/multicast routes; closing the Wintun handle
// destroys the virtual adapter itself with zero OS residue.
func CleanupAdapter(name string) error {
	for _, prefix := range targetedBroadcastRoutes {
		_ = runNetsh("interface", "ipv4", "delete", "route", prefix, name, "store=active")
	}
	log.Printf("[netcfg/windows] adapter %s cleaned up and closed", name)
	return nil
}

func setPrivateNetworkProfile(adapterName string) {
	// Pass adapter name via environment variable to avoid PowerShell quoting/injection issues.
	const psScript = `$p = Get-NetConnectionProfile -InterfaceAlias $env:LANPARTY_ADAPTER -ErrorAction Stop; ` +
		`if ($p.NetworkCategory -ne 'Private') { Set-NetConnectionProfile -InterfaceIndex $p.InterfaceIndex -NetworkCategory Private }`

	for attempt := 0; attempt < 4; attempt++ {
		if attempt > 0 {
			time.Sleep(800 * time.Millisecond)
		}
		cmd := exec.Command("powershell.exe", "-NoProfile", "-NonInteractive", "-Command", psScript)
		cmd.Env = append(cmd.Environ(), "LANPARTY_ADAPTER="+adapterName)
		if out, err := cmd.CombinedOutput(); err == nil {
			log.Printf("[netcfg/windows] adapter=%s network profile set to Private", adapterName)
			return
		} else if attempt == 3 {
			log.Printf("[netcfg/windows] warning: failed to set Private network profile for %s: %v (%s)",
				adapterName, err, string(out))
		}
	}
}

func runNetsh(args ...string) error {
	cmd := exec.Command("netsh", args...)
	out, err := cmd.CombinedOutput()
	if err != nil {
		return fmt.Errorf("netsh %v failed: %w (%s)", args, err, string(out))
	}
	return nil
}
