package tunnel

import (
	"fmt"
	"net"
	"net/netip"

	"github.com/ljyloi/lanparty/pkg/protocol"
	"github.com/vishvananda/netlink"
)

// ConfigureAdapter sets up the Linux TUN interface and the LAN discovery routes.
func ConfigureAdapter(cfg AdapterConfig) error {
	subnet := netip.MustParsePrefix(protocol.VirtualSubnetCIDR)
	ip, err := netip.ParseAddr(cfg.VirtualIP)
	if err != nil || !subnet.Contains(ip) || ip.As4()[3] == 0 || ip.As4()[3] == 255 {
		return fmt.Errorf("invalid virtual IPv4 address %q for %s", cfg.VirtualIP, subnet)
	}
	// The server supplies this field. Restrict the OS route to the subnet used by LANParty.
	if cfg.SubnetCIDR != protocol.VirtualSubnetCIDR {
		return fmt.Errorf("unsupported virtual subnet %q, expected %s", cfg.SubnetCIDR, subnet)
	}
	link, err := netlink.LinkByName(cfg.Name)
	if err != nil {
		return fmt.Errorf("find TUN: %w", err)
	}
	addr := &netlink.Addr{IPNet: &net.IPNet{IP: ip.AsSlice(), Mask: net.CIDRMask(subnet.Bits(), 32)}}
	if err := netlink.AddrAdd(link, addr); err != nil {
		return fmt.Errorf("assign virtual IP: %w", err)
	}
	if err := netlink.LinkSetMulticastOn(link); err != nil {
		return fmt.Errorf("enable multicast: %w", err)
	}
	if err := netlink.LinkSetUp(link); err != nil {
		return fmt.Errorf("bring TUN link up: %w", err)
	}
	for _, prefix := range targetedBroadcastRoutes {
		_, dst, err := net.ParseCIDR(prefix)
		if err != nil {
			return err
		}
		if err := netlink.RouteAdd(&netlink.Route{
			LinkIndex: link.Attrs().Index,
			Dst:       dst,
			Scope:     netlink.SCOPE_LINK,
			Priority:  cfg.Metric,
		}); err != nil {
			return fmt.Errorf("add discovery route %s: %w", prefix, err)
		}
	}
	return nil
}

// Closing the non-persistent TUN also removes its addresses and routes.
func CleanupAdapter(string) error {
	return nil
}
