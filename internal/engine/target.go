package engine

import (
	"context"
	"errors"
	"io"
	"net"
	"net/netip"
	"slices"
	"sync"
	"time"
)

// dialBudget bounds one proxied connect over every address and every link.
const dialBudget = 30 * time.Second

// localNets are destinations no internet link leads to: the LAN, and private networks such as
// Tailscale or Headscale (100.64.0.0/10). The proxy leaves those to the OS's routing table instead of
// forcing them out of an adapter, so a private network keeps working through it.
var localNets = []netip.Prefix{
	netip.MustParsePrefix("10.0.0.0/8"),
	netip.MustParsePrefix("172.16.0.0/12"),
	netip.MustParsePrefix("192.168.0.0/16"),
	netip.MustParsePrefix("100.64.0.0/10"),
	netip.MustParsePrefix("169.254.0.0/16"),
	netip.MustParsePrefix("fc00::/7"),
	netip.MustParsePrefix("fe80::/10"),
}

// IsLocal reports whether a is on the LAN or a private network rather than the internet.
func IsLocal(a netip.Addr) bool {
	a = a.Unmap().WithZone("")
	return slices.ContainsFunc(localNets, func(p netip.Prefix) bool { return p.Contains(a) })
}

// Resolve returns host's addresses, IPv4 first: more links have it.
func Resolve(ctx context.Context, host string) ([]netip.Addr, error) {
	if a, err := netip.ParseAddr(host); err == nil {
		return []netip.Addr{a.Unmap()}, nil
	}
	ips, err := net.DefaultResolver.LookupNetIP(ctx, "ip", host)
	if err != nil {
		return nil, err
	}
	for i := range ips {
		ips[i] = ips[i].Unmap()
	}
	slices.SortStableFunc(ips, func(a, b netip.Addr) int { return a.BitLen() - b.BitLen() })
	return ips, nil
}

// dialTarget connects a proxied flow. A nil Slot means it went out by the OS's own routes.
func (b *Balancer) dialTarget(ctx context.Context, host string, port int) (net.Conn, *Slot, Family, error) {
	addrs, err := Resolve(ctx, host)
	if err != nil {
		return nil, nil, Fam4, &dialError{rep: classify(err).rep, err: err}
	}
	lastErr := error(&dialError{rep: repHostUnreachable, err: errors.New("no address for " + host)})
	for _, a := range addrs {
		if IsLocal(a) {
			d := net.Dialer{Timeout: b.ConnectTimeout}
			c, err := d.DialContext(ctx, "tcp", netip.AddrPortFrom(a, uint16(port)).String())
			if err == nil {
				return c, nil, Fam4, nil
			}
			lastErr = &dialError{rep: classify(err).rep, err: err}
			continue
		}
		c, sl, f, err := b.DialTCP(ctx, a.String(), port)
		if err == nil {
			return c, sl, f, nil
		}
		lastErr = err
	}
	return nil, nil, Fam4, lastErr
}

// relay is Relay for a flow that may not have a Slot (see dialTarget).
func (b *Balancer) relay(client, up net.Conn, sl *Slot, f Family) {
	if sl != nil {
		Relay(client, up, sl, f, b.S)
		return
	}
	var wg sync.WaitGroup
	oneWay := func(dst, src net.Conn) {
		defer wg.Done()
		_, err := io.Copy(dst, src)
		if cw, ok := dst.(interface{ CloseWrite() error }); ok && err == nil {
			cw.CloseWrite()
			return
		}
		dst.Close()
		src.Close()
	}
	wg.Add(2)
	go oneWay(up, client)
	go oneWay(client, up)
	wg.Wait()
	client.Close()
	up.Close()
}
