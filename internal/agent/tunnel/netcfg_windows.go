//go:build windows

package tunnel

import (
	"context"
	"fmt"
	"log"
	"net"
	"net/netip"
	"os/exec"
	"sync"
	"syscall"
	"time"

	"github.com/ljyloi/lanparty/pkg/protocol"
	"golang.org/x/sys/windows"
)

type winProfileTask struct {
	cancel context.CancelFunc
	done   chan struct{}
}

var (
	winProfileMu    sync.Mutex
	winProfileTasks = make(map[string]*winProfileTask)
)

func winFirewallRuleDisplayName(adapterName string) string {
	return fmt.Sprintf("LANParty Virtual LAN (%s)", adapterName)
}

func winFirewallUnicastRuleDisplayName(adapterName string) string {
	return fmt.Sprintf("LANParty Virtual LAN Unicast (%s)", adapterName)
}

// ConfigureAdapter applies IPv4 address, subnet mask, MTU (1280), Interface Metric=1,
// targeted broadcast/multicast routes, a virtual-subnet-scoped inbound Windows Firewall
// allow rule, and switches the adapter's Windows Firewall profile from Public to Private.
func ConfigureAdapter(cfg AdapterConfig) error {
	subnet := netip.MustParsePrefix(protocol.VirtualSubnetCIDR)
	ip, err := netip.ParseAddr(cfg.VirtualIP)
	if err != nil || !ip.Is4() || !subnet.Contains(ip) || ip.As4()[3] == 0 || ip.As4()[3] == 255 {
		return fmt.Errorf("invalid virtual IPv4 address %q for %s", cfg.VirtualIP, subnet)
	}
	if cfg.SubnetCIDR != "" && cfg.SubnetCIDR != protocol.VirtualSubnetCIDR {
		return fmt.Errorf("unsupported virtual subnet %q, expected %s", cfg.SubnetCIDR, subnet)
	}
	mask := "255.255.255.0"
	subnetCIDR := protocol.VirtualSubnetCIDR
	if _, ipNet, err := net.ParseCIDR(subnetCIDR); err == nil && len(ipNet.Mask) == 4 {
		mask = fmt.Sprintf("%d.%d.%d.%d", ipNet.Mask[0], ipNet.Mask[1], ipNet.Mask[2], ipNet.Mask[3])
		subnetCIDR = ipNet.String()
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

	// Add an inbound Windows Defender Firewall allow rule synchronously via netsh (~30ms)
	// scoped strictly to unicast traffic where BOTH local and remote IPs belong to subnetCIDR
	// (10.10.0.0/24). Doing this synchronously guarantees Host SFU voice UDP (10.10.0.1:48100)
	// and unicast game ports are reachable immediately on room start before PowerShell finishes.
	unicastRule := winFirewallUnicastRuleDisplayName(cfg.Name)
	_ = runNetsh("advfirewall", "firewall", "delete", "rule", fmt.Sprintf("name=%s", unicastRule))
	if err := runNetsh("advfirewall", "firewall", "add", "rule",
		fmt.Sprintf("name=%s", unicastRule),
		"dir=in", "action=allow",
		fmt.Sprintf("localip=%s", subnetCIDR),
		fmt.Sprintf("remoteip=%s", subnetCIDR),
		"profile=any",
	); err == nil {
		log.Printf("[netcfg/windows] synchronous unicast firewall rule added adapter=%s subnet=%s", cfg.Name, subnetCIDR)
	} else {
		log.Printf("[netcfg/windows] warning: failed to add synchronous unicast firewall rule for %s: %v", cfg.Name, err)
	}

	// Cancel and wait for any prior background setup goroutine for this adapter name so an
	// older PowerShell Remove-NetFirewallRule cannot race and delete the newly created rule.
	profileCtx, cancel := context.WithCancel(context.Background())
	task := &winProfileTask{
		cancel: cancel,
		done:   make(chan struct{}),
	}
	winProfileMu.Lock()
	prev := winProfileTasks[cfg.Name]
	winProfileTasks[cfg.Name] = task
	winProfileMu.Unlock()
	if prev != nil {
		prev.cancel()
		select {
		case <-prev.done:
		case <-time.After(3 * time.Second):
		}
	}

	go func() {
		defer func() {
			winProfileMu.Lock()
			if winProfileTasks[cfg.Name] == task {
				delete(winProfileTasks, cfg.Name)
			}
			winProfileMu.Unlock()
			close(task.done)
		}()
		setupFirewallAndPrivateProfile(profileCtx, cfg.Name, subnetCIDR)
	}()

	log.Printf("[netcfg/windows] configured adapter=%s ip=%s mask=%s mtu=%d metric=%d routes=%v",
		cfg.Name, cfg.VirtualIP, mask, cfg.MTU, cfg.Metric, targetedBroadcastRoutes)
	return nil
}

// CleanupAdapter removes temporary broadcast/multicast routes and temporary virtual-LAN
// firewall rules; closing the Wintun handle destroys the virtual adapter itself with zero OS residue.
func CleanupAdapter(name string) error {
	winProfileMu.Lock()
	task := winProfileTasks[name]
	delete(winProfileTasks, name)
	winProfileMu.Unlock()

	if task != nil {
		task.cancel()
		select {
		case <-task.done:
		case <-time.After(2 * time.Second):
		}
	}

	for _, prefix := range targetedBroadcastRoutes {
		_ = runNetsh("interface", "ipv4", "delete", "route", prefix, name, "store=active")
	}
	_ = runNetsh("advfirewall", "firewall", "delete", "rule",
		fmt.Sprintf("name=%s", winFirewallRuleDisplayName(name)))
	_ = runNetsh("advfirewall", "firewall", "delete", "rule",
		fmt.Sprintf("name=%s", winFirewallUnicastRuleDisplayName(name)))
	log.Printf("[netcfg/windows] adapter %s cleaned up and closed", name)
	return nil
}

func setupFirewallAndPrivateProfile(ctx context.Context, adapterName, subnetCIDR string) {
	ruleName := winFirewallRuleDisplayName(adapterName)

	// 1. Add an interface-scoped inbound allow rule for the LANParty Wintun adapter so LAN
	// broadcast/multicast discovery packets (255.255.255.255, 224.0.2.60) from peers in
	// subnetCIDR are also allowed even before NLA switches the profile to Private.
	const fwScript = `Remove-NetFirewallRule -DisplayName $env:LANPARTY_FW_RULE -ErrorAction SilentlyContinue; ` +
		`New-NetFirewallRule -DisplayName $env:LANPARTY_FW_RULE -Direction Inbound -Action Allow ` +
		`-InterfaceAlias $env:LANPARTY_ADAPTER -RemoteAddress $env:LANPARTY_SUBNET -Profile Any -ErrorAction Stop | Out-Null`

	if ctx.Err() == nil {
		cmd := exec.CommandContext(ctx, "powershell.exe", "-NoProfile", "-NonInteractive", "-Command", fwScript)
		hideConsoleWindow(cmd)
		cmd.Env = append(cmd.Environ(),
			"LANPARTY_ADAPTER="+adapterName,
			"LANPARTY_SUBNET="+subnetCIDR,
			"LANPARTY_FW_RULE="+ruleName,
		)
		out, err := cmd.CombinedOutput()
		if ctx.Err() != nil {
			// CleanupAdapter canceled us while PowerShell was running; ensure no rule is left behind.
			_ = runNetsh("advfirewall", "firewall", "delete", "rule", fmt.Sprintf("name=%s", ruleName))
			return
		}
		if err == nil {
			log.Printf("[netcfg/windows] interface-scoped firewall rule added adapter=%s subnet=%s", adapterName, subnetCIDR)
		} else {
			log.Printf("[netcfg/windows] warning: failed to add interface-scoped firewall rule for %s: %v (%s)",
				adapterName, err, string(out))
		}
	}

	// 2. Also switch the NLA profile to Private (best-effort with brief retries) so games
	// that inspect Windows's network category see a Private LAN.
	const psScript = `$p = Get-NetConnectionProfile -InterfaceAlias $env:LANPARTY_ADAPTER -ErrorAction Stop; ` +
		`if ($p.NetworkCategory -ne 'Private') { Set-NetConnectionProfile -InterfaceIndex $p.InterfaceIndex -NetworkCategory Private }`

	for attempt := 0; attempt < 4; attempt++ {
		if attempt > 0 {
			timer := time.NewTimer(800 * time.Millisecond)
			select {
			case <-ctx.Done():
				timer.Stop()
				return
			case <-timer.C:
			}
		}
		if ctx.Err() != nil {
			return
		}
		cmd := exec.CommandContext(ctx, "powershell.exe", "-NoProfile", "-NonInteractive", "-Command", psScript)
		hideConsoleWindow(cmd)
		cmd.Env = append(cmd.Environ(), "LANPARTY_ADAPTER="+adapterName)
		if out, err := cmd.CombinedOutput(); err == nil {
			log.Printf("[netcfg/windows] adapter=%s network profile set to Private", adapterName)
			return
		} else if attempt == 3 && ctx.Err() == nil {
			log.Printf("[netcfg/windows] warning: failed to set Private network profile for %s: %v (%s)",
				adapterName, err, string(out))
		}
	}
}

func runNetsh(args ...string) error {
	cmd := exec.Command("netsh", args...)
	hideConsoleWindow(cmd)
	out, err := cmd.CombinedOutput()
	if err != nil {
		return fmt.Errorf("netsh %v failed: %w (%s)", args, err, string(out))
	}
	return nil
}

func hideConsoleWindow(cmd *exec.Cmd) {
	if cmd == nil {
		return
	}
	cmd.SysProcAttr = &syscall.SysProcAttr{
		HideWindow:    true,
		CreationFlags: windows.CREATE_NO_WINDOW,
	}
}
