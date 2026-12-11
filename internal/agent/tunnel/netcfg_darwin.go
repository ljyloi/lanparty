//go:build darwin

package tunnel

import (
	"fmt"
	"log"
	"net/netip"
	"os/exec"
	"strconv"
	"strings"
	"sync"

	"github.com/ljyloi/lanparty/pkg/protocol"
)

var (
	darwinRoutesMu             sync.Mutex
	darwinAddedDiscoveryRoutes = make(map[string][]string)
)

// ConfigureAdapter assigns the virtual IPv4 address, MTU, subnet route, and
// targeted LAN game discovery routes on a macOS utun interface.
func ConfigureAdapter(cfg AdapterConfig) error {
	subnet := netip.MustParsePrefix(protocol.VirtualSubnetCIDR)
	ip, err := netip.ParseAddr(cfg.VirtualIP)
	if err != nil || !ip.Is4() || !subnet.Contains(ip) || ip.As4()[3] == 0 || ip.As4()[3] == 255 {
		return fmt.Errorf("invalid virtual IPv4 address %q for %s", cfg.VirtualIP, subnet)
	}
	if cfg.SubnetCIDR != protocol.VirtualSubnetCIDR {
		return fmt.Errorf("unsupported virtual subnet %q, expected %s", cfg.SubnetCIDR, subnet)
	}
	if !isValidDarwinUTunName(cfg.Name) {
		return fmt.Errorf("invalid macOS utun interface name %q", cfg.Name)
	}

	if err := checkDarwinVirtualSubnetRoutes(subnet, cfg.Name); err != nil {
		return err
	}

	// macOS utun devices are point-to-point interfaces; configuring local and peer
	// addresses identically with a /24 netmask matches wireguard-tools wg-quick.
	ifconfigArgs := []string{cfg.Name, "inet", cfg.VirtualIP, cfg.VirtualIP, "netmask", "255.255.255.0"}
	if cfg.MTU > 0 {
		ifconfigArgs = append(ifconfigArgs, "mtu", strconv.Itoa(cfg.MTU))
	}
	ifconfigArgs = append(ifconfigArgs, "up")
	if err := runDarwinCmd("/sbin/ifconfig", ifconfigArgs...); err != nil {
		return fmt.Errorf("configure utun interface %s: %w", cfg.Name, err)
	}

	if err := runDarwinCmd("/sbin/route", "-n", "add", "-net", subnet.String(), "-interface", cfg.Name); err != nil {
		return fmt.Errorf("add subnet route %s on %s: %w", subnet, cfg.Name, err)
	}

	var added []string
	for _, prefix := range targetedBroadcastRoutes {
		hostIP := strings.Split(prefix, "/")[0]
		if err := runDarwinCmd("/sbin/route", "-n", "add", "-host", hostIP, "-interface", cfg.Name); err != nil {
			log.Printf("[netcfg/darwin] warning: add discovery route %s on %s failed: %v", hostIP, cfg.Name, err)
		} else {
			added = append(added, hostIP)
		}
	}
	darwinRoutesMu.Lock()
	darwinAddedDiscoveryRoutes[cfg.Name] = added
	darwinRoutesMu.Unlock()

	if err := checkDarwinVirtualSubnetRoutes(subnet, cfg.Name); err != nil {
		_ = CleanupAdapter(cfg.Name)
		return err
	}

	log.Printf("[netcfg/darwin] configured adapter=%s ip=%s subnet=%s mtu=%d routes=%v",
		cfg.Name, cfg.VirtualIP, subnet, cfg.MTU, added)
	return nil
}

// CleanupAdapter deletes temporary routes associated with the macOS utun interface.
// Closing the utun file descriptor also destroys the kernel interface automatically.
func CleanupAdapter(name string) error {
	if !isValidDarwinUTunName(name) {
		return nil
	}
	darwinRoutesMu.Lock()
	added := darwinAddedDiscoveryRoutes[name]
	delete(darwinAddedDiscoveryRoutes, name)
	darwinRoutesMu.Unlock()

	for _, hostIP := range added {
		_ = runDarwinCmd("/sbin/route", "-n", "delete", "-host", hostIP, "-interface", name)
	}
	_ = runDarwinCmd("/sbin/route", "-n", "delete", "-net", protocol.VirtualSubnetCIDR, "-interface", name)
	log.Printf("[netcfg/darwin] adapter %s cleaned up", name)
	return nil
}

func checkDarwinVirtualSubnetRoutes(subnet netip.Prefix, ownIface string) error {
	out, err := exec.Command("/usr/sbin/netstat", "-rn", "-f", "inet").CombinedOutput()
	if err != nil {
		return fmt.Errorf("inspect macOS IPv4 route table: %w (%s)", err, strings.TrimSpace(string(out)))
	}
	return checkDarwinRouteTableConflicts(string(out), subnet, ownIface)
}

func runDarwinCmd(bin string, args ...string) error {
	out, err := exec.Command(bin, args...).CombinedOutput()
	if err != nil {
		return fmt.Errorf("%s %v failed: %w (%s)", bin, args, err, strings.TrimSpace(string(out)))
	}
	return nil
}
