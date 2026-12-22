package tunnel

import (
	"context"
	"fmt"
	"net"
	"strings"
	"sync"
	"time"

	"golang.zx2c4.com/wireguard/conn"
	"golang.zx2c4.com/wireguard/device"
	"golang.zx2c4.com/wireguard/tun"
)

// PeerConfig holds WireGuard peer parameters applied to the user-space engine.
type PeerConfig struct {
	PeerID              uint64
	VirtualIP           string
	PublicKeyBase64     string
	Endpoint            string
	AllowedIPs          []string
	PersistentKeepalive int
	SkipBroadcastFanout bool
}

// EngineConfig configures the local user-space WireGuard instance.
type EngineConfig struct {
	AdapterName   string
	PrivateKeyHex string
	VirtualIP     string
	SubnetCIDR    string
	MTU           int
	IsHost        bool
	LogLevel      int
}

// Engine abstracts the user-space WireGuard device (wireguard-go + wintun).
type Engine interface {
	Start(ctx context.Context, cfg EngineConfig) error
	AddOrUpdatePeer(peer PeerConfig) error
	RemovePeer(publicKeyBase64 string) error
	PingVirtualIP(ctx context.Context, targetIP string, count int, timeout time.Duration) (PingResult, error)
	Close() error
}

// WireGuardEngine wraps a user-space wireguard-go Device backed by a custom conn.Bind
// and either a real OS TUN (Wintun on Windows) or an injected MemoryTUN (for tests).
type WireGuardEngine struct {
	bind      conn.Bind
	customTUN tun.Device

	mu         sync.Mutex
	dev        *device.Device
	tunDev     tun.Device
	intercept  *InterceptTUN
	managedTUN bool
	adapter    string
}

// NewWireGuardEngine creates a WireGuardEngine. If customTUN is nil, Start will create
// an OS TUN adapter (Wintun on Windows) and configure its IP/MTU automatically.
func NewWireGuardEngine(bind conn.Bind, customTUN tun.Device) *WireGuardEngine {
	return &WireGuardEngine{
		bind:      bind,
		customTUN: customTUN,
	}
}

// Start brings up the WireGuard device and applies local private key configuration.
func (e *WireGuardEngine) Start(_ context.Context, cfg EngineConfig) error {
	e.mu.Lock()
	defer e.mu.Unlock()

	if e.dev != nil {
		return fmt.Errorf("wireguard engine already started")
	}

	var tunDev tun.Device
	var err error
	managed := false
	adapterName := cfg.AdapterName

	if e.customTUN != nil {
		tunDev = e.customTUN
	} else {
		tunDev, err = createSystemTUN(cfg.AdapterName, cfg.MTU)
		if err != nil {
			return err
		}
		adapterName, err = tunDev.Name()
		if err != nil {
			_ = tunDev.Close()
			return fmt.Errorf("get TUN adapter name: %w", err)
		}
		managed = true
	}

	logLevel := cfg.LogLevel
	if logLevel == 0 {
		logLevel = device.LogLevelError
	}
	intercept := NewInterceptTUN(tunDev, cfg.VirtualIP, cfg.SubnetCIDR, cfg.IsHost)
	logger := device.NewLogger(logLevel, fmt.Sprintf("[wg/%s] ", adapterName))
	dev := device.NewDevice(intercept, e.bind, logger)

	uapi := fmt.Sprintf("private_key=%s\nlisten_port=0\n", cfg.PrivateKeyHex)
	if err := dev.IpcSet(uapi); err != nil {
		dev.Close()
		if managed {
			_ = tunDev.Close()
		}
		return fmt.Errorf("configure wireguard private key: %w", err)
	}

	if err := dev.Up(); err != nil {
		dev.Close()
		if managed {
			_ = tunDev.Close()
		}
		return fmt.Errorf("bring wireguard device up: %w", err)
	}

	if managed {
		if err := ConfigureAdapter(AdapterConfig{
			Name:       adapterName,
			VirtualIP:  cfg.VirtualIP,
			SubnetCIDR: cfg.SubnetCIDR,
			MTU:        cfg.MTU,
			Metric:     1,
		}); err != nil {
			_ = CleanupAdapter(adapterName)
			dev.Close()
			return fmt.Errorf("configure OS adapter %q: %w", adapterName, err)
		}
	}

	e.dev = dev
	e.tunDev = tunDev
	e.intercept = intercept
	e.managedTUN = managed
	e.adapter = adapterName
	return nil
}

// SetHubMode dynamically updates InterceptTUN's Star Hub forwarding mode and trusted Hub IP
// without restarting the WireGuard device or OS TUN adapter. Pass hubIP="" in Mesh mode.
func (e *WireGuardEngine) SetHubMode(isHub bool, hubIP string) {
	e.mu.Lock()
	it := e.intercept
	e.mu.Unlock()
	if it != nil {
		it.SetHubMode(isHub, net.ParseIP(strings.TrimSpace(hubIP)))
	}
}

// InterceptStats returns broadcast fan-out and Host L3 forwarding counters.
func (e *WireGuardEngine) InterceptStats() (broadcastSent, broadcastInjected, hostL3Forwarded uint64) {
	e.mu.Lock()
	it := e.intercept
	e.mu.Unlock()
	if it == nil {
		return 0, 0, 0
	}
	return it.Stats()
}

// IpcGet returns the WireGuard UAPI status string (for diagnostics and testing).
func (e *WireGuardEngine) IpcGet() (string, error) {
	e.mu.Lock()
	dev := e.dev
	e.mu.Unlock()
	if dev == nil {
		return "", fmt.Errorf("wireguard engine not started")
	}
	return dev.IpcGet()
}

// SetVoicePriorityPort configures the Host SFU UDP port prioritized in InterceptTUN.
func (e *WireGuardEngine) SetVoicePriorityPort(port uint16) {
	e.mu.Lock()
	it := e.intercept
	e.mu.Unlock()
	if it != nil {
		it.SetVoicePriorityPort(port)
	}
}

// SetStreamBulkPort configures the live stream UDP port placed into the P2 Bulk drop-tail queue.
func (e *WireGuardEngine) SetStreamBulkPort(port uint16) {
	e.mu.Lock()
	it := e.intercept
	e.mu.Unlock()
	if it != nil {
		it.SetStreamBulkPort(port)
	}
}

// BulkDropped returns the cumulative count of P2 live-stream packets dropped by InterceptTUN
// when the bulk queue saturated, used as an early local congestion signal by ABR.
func (e *WireGuardEngine) BulkDropped() uint64 {
	e.mu.Lock()
	it := e.intercept
	e.mu.Unlock()
	if it == nil {
		return 0
	}
	return it.BulkDropped()
}

// OpenVirtualUDP binds an in-process IPv4/UDP socket directly on InterceptTUN's local virtual IP.
func (e *WireGuardEngine) OpenVirtualUDP(port uint16) (*VirtualUDPConn, error) {
	e.mu.Lock()
	it := e.intercept
	e.mu.Unlock()
	if it == nil {
		return nil, fmt.Errorf("wireguard engine not started")
	}
	return it.OpenLocalUDP(port)
}

// PingVirtualIP sends encrypted in-tunnel ICMP Echo probes to targetIP.
func (e *WireGuardEngine) PingVirtualIP(ctx context.Context, targetIP string, count int, timeout time.Duration) (PingResult, error) {
	e.mu.Lock()
	it := e.intercept
	e.mu.Unlock()
	if it == nil {
		return PingResult{}, fmt.Errorf("wireguard engine not started")
	}
	return it.PingVirtualIP(ctx, targetIP, count, timeout)
}

// AddOrUpdatePeer registers or updates a remote WireGuard peer via UAPI.
func (e *WireGuardEngine) AddOrUpdatePeer(peer PeerConfig) error {
	e.mu.Lock()
	dev := e.dev
	it := e.intercept
	e.mu.Unlock()

	if dev == nil {
		return fmt.Errorf("wireguard engine not started")
	}

	pubHex, err := Base64KeyToHex(peer.PublicKeyBase64)
	if err != nil {
		return err
	}

	var b strings.Builder
	fmt.Fprintf(&b, "public_key=%s\n", pubHex)
	if peer.Endpoint != "" {
		fmt.Fprintf(&b, "endpoint=%s\n", peer.Endpoint)
	}
	if len(peer.AllowedIPs) > 0 {
		b.WriteString("replace_allowed_ips=true\n")
		for _, cidr := range peer.AllowedIPs {
			fmt.Fprintf(&b, "allowed_ip=%s\n", cidr)
		}
	}
	if peer.PersistentKeepalive >= 0 {
		fmt.Fprintf(&b, "persistent_keepalive_interval=%d\n", peer.PersistentKeepalive)
	}

	if err := dev.IpcSet(b.String()); err != nil {
		return fmt.Errorf("apply peer %d config: %w", peer.PeerID, err)
	}
	if it != nil && peer.VirtualIP != "" && !peer.SkipBroadcastFanout {
		it.AddPeerIP(peer.PublicKeyBase64, peer.VirtualIP)
	}
	return nil
}

// RemovePeer removes a disconnected peer from the WireGuard device.
func (e *WireGuardEngine) RemovePeer(publicKeyBase64 string) error {
	e.mu.Lock()
	dev := e.dev
	it := e.intercept
	e.mu.Unlock()

	if it != nil {
		it.RemovePeerIP(publicKeyBase64)
	}
	if dev == nil {
		return nil
	}
	pubHex, err := Base64KeyToHex(publicKeyBase64)
	if err != nil {
		return err
	}
	uapi := fmt.Sprintf("public_key=%s\nremove=true\n", pubHex)
	return dev.IpcSet(uapi)
}

// Close shuts down the WireGuard device and cleans up the virtual adapter.
func (e *WireGuardEngine) Close() error {
	e.mu.Lock()
	dev := e.dev
	managed := e.managedTUN
	adapter := e.adapter
	e.dev = nil
	e.tunDev = nil
	e.intercept = nil
	e.managedTUN = false
	e.mu.Unlock()

	if managed {
		_ = CleanupAdapter(adapter)
	}
	if dev != nil {
		dev.Close()
	}
	return nil
}
