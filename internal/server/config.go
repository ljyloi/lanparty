package server

const (
	DefaultHTTPAddr   = "127.0.0.1:8080"
	DefaultUDPAddr    = ":3478"
	DefaultSubnetCIDR = "10.10.0.0/24"
	DefaultHostIP     = "10.10.0.1"
	DefaultMTU        = 1280
	DefaultMaxPlayers = 16
)

// Config holds runtime settings for the public signaling and relay server.
type Config struct {
	HTTPAddr    string
	TLSCertFile string
	TLSKeyFile  string
	UDPAddr     string
	PublicRelay string
	GroupSecret string
	SubnetCIDR  string
	MTU         int
	MaxPlayers  int
}

// DefaultConfig returns sensible defaults for a lightweight VPS deployment.
func DefaultConfig() Config {
	return Config{
		HTTPAddr:   DefaultHTTPAddr,
		UDPAddr:    DefaultUDPAddr,
		SubnetCIDR: DefaultSubnetCIDR,
		MTU:        DefaultMTU,
		MaxPlayers: DefaultMaxPlayers,
	}
}
