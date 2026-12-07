package agent

import "github.com/ljyloi/lanparty/pkg/protocol"

const (
	DefaultAdapterName = "LANParty"
	DefaultMTU         = 1280
	DefaultFallbackMs  = 1500
)

// Config defines startup parameters for a Host or Guest client agent.
type Config struct {
	ServerURL     string
	RelayAddr     string
	GroupSecret   string
	RoomCode      string
	RoomPass      string
	Role          protocol.Role
	PlayerName    string
	Game          string
	Title         string
	GamePort      uint16
	AdapterName   string
	MTU           int
	DisableDirect bool
}

// DefaultConfig returns sensible client defaults.
func DefaultConfig() Config {
	return Config{
		ServerURL:   "ws://127.0.0.1:8080/ws",
		AdapterName: DefaultAdapterName,
		MTU:         DefaultMTU,
	}
}
