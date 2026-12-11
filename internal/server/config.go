package server

import (
	"time"

	"github.com/ljyloi/lanparty/pkg/protocol"
)

const (
	DefaultHTTPAddr            = "127.0.0.1:8080"
	DefaultUDPAddr             = ":3478"
	DefaultSubnetCIDR          = protocol.VirtualSubnetCIDR
	DefaultHostIP              = "10.10.0.1"
	DefaultMTU                 = 1280
	DefaultMaxPlayers          = 16
	DefaultMaxRooms            = 256
	DefaultMaxWSConns          = 1024
	DefaultReconnectGrace      = 25 * time.Second
	DefaultRelayMaxPPS         = 2000
	DefaultRelayMaxBytesPerSec = 4 * 1024 * 1024 // 4 MiB/s (~32 Mbps) per peer
	DefaultEchoMaxPPSPerIP     = 40
	DefaultEchoMaxPPSGlobal    = 600
)

// Config holds runtime settings for the public signaling and relay server.
type Config struct {
	HTTPAddr            string
	TLSCertFile         string
	TLSKeyFile          string
	UDPAddr             string
	UDPAddr2            string // Secondary UDP Echo address for dual-port NAT type detection ("off" disables, "" auto-derives port+1 or :0)
	PublicRelay         string
	PublicEcho2         string // Public host:port advertised for secondary Echo (optional; auto-derived from PublicRelay + UDPAddr2 port)
	GroupSecret         string
	SubnetCIDR          string
	MTU                 int
	MaxPlayers          int
	MaxRooms            int
	MaxWSConns          int
	ReconnectGrace      time.Duration
	RelayMaxPPS         int
	RelayMaxBytesPerSec int
}

// DefaultConfig returns sensible defaults for a lightweight VPS deployment.
func DefaultConfig() Config {
	return Config{
		HTTPAddr:            DefaultHTTPAddr,
		UDPAddr:             DefaultUDPAddr,
		SubnetCIDR:          DefaultSubnetCIDR,
		MTU:                 DefaultMTU,
		MaxPlayers:          DefaultMaxPlayers,
		MaxRooms:            DefaultMaxRooms,
		MaxWSConns:          DefaultMaxWSConns,
		ReconnectGrace:      DefaultReconnectGrace,
		RelayMaxPPS:         DefaultRelayMaxPPS,
		RelayMaxBytesPerSec: DefaultRelayMaxBytesPerSec,
	}
}
