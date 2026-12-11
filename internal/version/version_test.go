package version

import "testing"

func TestString(t *testing.T) {
	origV, origC := Version, Commit
	t.Cleanup(func() {
		Version, Commit = origV, origC
	})

	Version, Commit = "", ""
	if got := String(); got != "dev" {
		t.Fatalf("expected dev, got %q", got)
	}

	Version, Commit = "v0.1.0", ""
	if got := String(); got != "v0.1.0" {
		t.Fatalf("expected v0.1.0, got %q", got)
	}

	Version, Commit = "v0.1.0", "ee36026"
	if got := String(); got != "v0.1.0 (ee36026)" {
		t.Fatalf("expected v0.1.0 (ee36026), got %q", got)
	}
}
