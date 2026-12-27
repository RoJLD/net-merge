package engine

import (
	"net/netip"
	"testing"
)

func TestLocalAddresses(t *testing.T) {
	for a, want := range map[string]bool{
		"100.64.0.7": true, "100.127.255.1": true, "192.168.1.1": true, "10.1.2.3": true, "fd7a:115c:a1e0::1": true,
		"::ffff:10.0.0.1": true, "fe80::1%eth0": true,
		"100.128.0.1": false, "100.63.0.1": false, "1.1.1.1": false, "2606:4700::1111": false,
	} {
		if got := IsLocal(netip.MustParseAddr(a)); got != want {
			t.Errorf("IsLocal(%s) = %v, want %v", a, got, want)
		}
	}
}
