package tunnel

import (
	"net/netip"
	"strings"
	"testing"

	"github.com/ljyloi/lanparty/pkg/protocol"
)

func TestNormalizeDarwinTUNName(t *testing.T) {
	cases := map[string]string{
		"":          "utun",
		"LANParty":  "utun",
		"wg0":       "utun",
		"utun":      "utun",
		"utun0":     "utun0",
		"utun12":    "utun12",
		"utun-1":    "utun",
		"utun4;rm":  "utun",
		"  utun3  ": "utun3",
	}
	for in, want := range cases {
		if got := normalizeDarwinTUNName(in); got != want {
			t.Errorf("normalizeDarwinTUNName(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestParseDarwinIPv4Destination(t *testing.T) {
	cases := []struct {
		in   string
		want string
		ok   bool
	}{
		{"default", "0.0.0.0/0", true},
		{"0/1", "0.0.0.0/1", true},
		{"128.0/1", "128.0.0.0/1", true},
		{"10/8", "10.0.0.0/8", true},
		{"10.10.0/24", "10.10.0.0/24", true},
		{"192.168.1", "192.168.1.0/24", true},
		{"10.10.0.1", "10.10.0.1/32", true},
		{"224.0.0/4", "224.0.0.0/4", true},
		{"127", "127.0.0.0/8", true},
		{"169.254", "169.254.0.0/16", true},
		{"224.0.0.251%en0", "224.0.0.251/32", true},
		{"bad.addr/24", "", false},
		{"10.10.0/33", "", false},
	}
	for _, tc := range cases {
		got, ok := parseDarwinIPv4Destination(tc.in)
		if ok != tc.ok {
			t.Errorf("parseDarwinIPv4Destination(%q) ok=%v, want %v", tc.in, ok, tc.ok)
			continue
		}
		if ok && got.String() != tc.want {
			t.Errorf("parseDarwinIPv4Destination(%q) = %s, want %s", tc.in, got, tc.want)
		}
	}
}

func TestCheckDarwinRouteTableConflicts(t *testing.T) {
	subnet := netip.MustParsePrefix(protocol.VirtualSubnetCIDR)

	cleanTable := `Routing tables

Internet:
Destination        Gateway            Flags               Netif Expire
default            192.168.1.1        UGScg                 en0
0/1                10.8.0.1           UGSc                utun2
128.0/1            10.8.0.1           UGSc                utun2
10.10.0/24         link#20            UCS                 utun4
127                127.0.0.1          UCS                   lo0
192.168.1          link#14            UCS                   en0
224.0.0/4          link#14            UmCS                  en0
`
	if err := checkDarwinRouteTableConflicts(cleanTable, subnet, "utun4"); err != nil {
		t.Fatalf("expected clean table to pass, got: %v", err)
	}

	conflictTable := `Routing tables

Internet:
Destination        Gateway            Flags               Netif Expire
default            192.168.1.1        UGScg                 en0
10/8               10.0.0.1           UGSc                utun1
`
	err := checkDarwinRouteTableConflicts(conflictTable, subnet, "utun4")
	if err == nil {
		t.Fatal("expected conflict error for 10/8 on utun1")
	}
	if !strings.Contains(err.Error(), "10.0.0.0/8") || !strings.Contains(err.Error(), "utun1") {
		t.Fatalf("unexpected conflict error: %v", err)
	}

	// macOS 12 and earlier emit 6 columns: Destination Gateway Flags Refs Use Netif.
	legacyCleanTable := `Routing tables

Internet:
Destination        Gateway            Flags        Refs      Use   Netif Expire
default            192.168.1.1        UGScg          32        0     en0
10.10.0/24         link#19            UCS             1        0   utun4
127                127.0.0.1          UCS             0        0     lo0
`
	if err := checkDarwinRouteTableConflicts(legacyCleanTable, subnet, "utun4"); err != nil {
		t.Fatalf("expected macOS <= 12 table with own utun4 to pass, got: %v", err)
	}
	if err := checkDarwinRouteTableConflicts(legacyCleanTable, subnet, "utun5"); err == nil || !strings.Contains(err.Error(), "utun4") {
		t.Fatalf("expected conflict on utun4 for macOS <= 12 table, got: %v", err)
	}
}
