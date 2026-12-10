package server

import (
	"time"

	"github.com/ljyloi/lanparty/pkg/protocol"
)

const (
	DefaultHTTPAddr       = "127.0.0.1:8080"
	DefaultUDPAddr        = ":3478"
	DefaultSubnetCIDR     = protocol.VirtualSubnetCIDR
	DefaultHostIP         = "10.10.0.1"
	DefaultMTU            = 1280
	DefaultMaxPlayers     = 16
	DefaultReconnectGrace = 25 * time.Second
)

// Config holds runtime settings for the public signaling and relay server.
type Config struct {
	HTTPAddr       string
	TLSCertFile    string
	TLSKeyFile     string
	UDPAddr        string
	PublicRelay    string
	GroupSecret    string
	SubnetCIDR     string
	MTU            int
	MaxPlayers     int
	ReconnectGrace time.Duration
}

// DefaultConfig returns sensible defaults for a lightweight VPS deployment.
func DefaultConfig() Config {
	return Config{
		HTTPAddr:       DefaultHTTPAddr,
		UDPAddr:        DefaultUDPAddr,
		SubnetCIDR:     DefaultSubnetCIDR,
		MTU:            DefaultMTU,
		MaxPlayers:     DefaultMaxPlayers,
		ReconnectGrace: DefaultReconnectGrace,
	}
}
