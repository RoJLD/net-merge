package engine

import (
	"context"
	"net"
	"net/netip"
	"strconv"
)

// DialFunc connects through one particular link.
type DialFunc = func(ctx context.Context, network, addr string) (net.Conn, error)

// Link is one adapter, for a caller that spreads the work itself, such as one file fetched in
// pieces over every link (internal/fetch).
type Link struct {
	Name string
	b    *Balancer
	sl   *Slot // nil: the OS's own routes
}

// DirectLink leaves the route to the OS, for a server on the LAN or a private network.
func DirectLink() Link { return Link{Name: "direct"} }

// Links are the adapters that can carry traffic right now.
func (b *Balancer) Links() []Link {
	b.S.mu.Lock()
	slots := append([]*Slot(nil), b.S.slots...)
	b.S.mu.Unlock()
	var out []Link
	for _, sl := range slots {
		l := Link{Name: sl.Name, b: b, sl: sl}
		if l.Up() {
			out = append(out, l)
		}
	}
	return out
}

func (l Link) Up() bool {
	return l.sl == nil || l.b.S.usable(l.sl, Fam4) || l.b.S.usable(l.sl, Fam6)
}

// DialContext connects through this link only, with the signature http.Transport wants.
func (l Link) DialContext(ctx context.Context, network, addr string) (net.Conn, error) {
	if l.sl == nil {
		return (&net.Dialer{}).DialContext(ctx, network, addr)
	}
	host, port, err := splitTarget(addr)
	if err != nil {
		return nil, err
	}
	ips, err := Resolve(ctx, host)
	if err != nil {
		return nil, err
	}
	lastErr := error(&net.AddrError{Err: "no address this link can reach", Addr: addr})
	for _, ip := range ips {
		f, network := Fam4, "tcp4"
		if ip.Is6() {
			f, network = Fam6, "tcp6"
		}
		if !l.b.S.usable(l.sl, f) {
			continue
		}
		c, err := l.dial(ctx, f, network, ip, port)
		if err == nil {
			return c, nil
		}
		if lastErr = err; ctx.Err() != nil {
			break
		}
	}
	return nil, lastErr
}

func (l Link) dial(ctx context.Context, f Family, network string, ip netip.Addr, port int) (net.Conn, error) {
	s := l.b.S
	s.hold(l.sl, f)
	c, err := l.b.dialOn(ctx, l.sl, f, network, net.JoinHostPort(ip.String(), strconv.Itoa(port)))
	if err != nil {
		s.ReleaseFor(l.sl, f)
		if cl := classify(err); cl.linkDown {
			s.Fail(l.sl, f, l.b.FailCooldown)
		} else if cl.retry && ctx.Err() == nil {
			s.Suspect(l.sl, f)
		}
		return nil, err
	}
	return &slotConn{TCPConn: c.(*net.TCPConn), sl: l.sl, fam: f, s: s, activity: s.track(l.sl, f)}, nil
}
