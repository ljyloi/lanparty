package tunnel

// AdapterConfig holds virtual adapter tuning parameters.
type AdapterConfig struct {
	Name       string
	VirtualIP  string
	SubnetCIDR string
	MTU        int
	Metric     int
}

// Target only the LAN game discovery addresses without replacing a default route.
var targetedBroadcastRoutes = []string{
	"255.255.255.255/32", // Civilization VI, Stardew Valley, etc.
	"224.0.2.60/32",      // Minecraft LAN discovery
}
