package version

// Version and Commit are injected at build time via -ldflags.
var (
	Version = "dev"
	Commit  = ""
)

// String returns a human-readable build version string.
func String() string {
	v := Version
	if v == "" {
		v = "dev"
	}
	if Commit != "" {
		return v + " (" + Commit + ")"
	}
	return v
}
