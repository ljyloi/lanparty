package tunnel

import "context"

// PeerConfig holds WireGuard peer parameters applied to the user-space engine.
type PeerConfig struct {
	PublicKey           string
	AllowedIPs          []string
	PersistentKeepalive int
}

// EngineConfig configures the local user-space WireGuard instance.
type EngineConfig struct {
	AdapterName string
	PrivateKey  string
	VirtualIP   string
	SubnetCIDR  string
	MTU         int
	IsHost      bool
}

// Engine abstracts the user-space WireGuard device (wireguard-go + wintun).
// Phase 1 will provide the concrete wireguard-go implementation behind this interface.
type Engine interface {
	Start(ctx context.Context, cfg EngineConfig) error
	AddOrUpdatePeer(peer PeerConfig) error
	RemovePeer(publicKey string) error
	Close() error
}
