package engine

import (
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"net/netip"
	"sync"
	"time"
)

const (
	udpPeerIdle  = 2 * time.Minute  // forget a peer after this long without a packet
	udpPeerQuiet = 10 * time.Second // and stop counting it as load after this long
	udpMaxPeers  = 8192
	udpLookups   = 16 // host names being resolved at once
)

// udpAssoc is one SOCKS5 UDP ASSOCIATE: an application's UDP socket, spread over the links. Each peer
// stays on one link, since it must keep seeing one address, but different peers use different links,
// which is what makes a torrent client's uTP transfers add up. One socket per link serves every peer.
type udpAssoc struct {
	b       *Balancer
	local   *net.UDPConn // faces the application
	client  netip.AddrPort
	appPort uint16
	lookups chan struct{}

	mu     sync.Mutex
	closed bool
	socks  map[udpSockKey]net.PacketConn
	peers  map[netip.AddrPort]*udpPeer
}

type udpSockKey struct {
	sl  *Slot // nil: the OS's own routes, for the LAN and private networks
	fam Family
}

type udpPeer struct {
	key     udpSockKey
	held    bool // counted as load on its link
	last    time.Time
	checked time.Time
}

func (b *Balancer) serveUDP(c net.Conn) {
	defer c.Close()
	tcpLocal, ok1 := c.LocalAddr().(*net.TCPAddr)
	tcpClient, ok2 := c.RemoteAddr().(*net.TCPAddr)
	if !ok1 || !ok2 {
		socksRefuse(c, repFailure)
		return
	}
	local, err := net.ListenUDP("udp", &net.UDPAddr{IP: tcpLocal.IP, Zone: tcpLocal.Zone})
	if err != nil {
		socksRefuse(c, repFailure)
		return
	}
	a := &udpAssoc{b: b, local: local, lookups: make(chan struct{}, udpLookups),
		client: netip.AddrPortFrom(tcpClient.AddrPort().Addr().Unmap(), 0),
		socks:  map[udpSockKey]net.PacketConn{}, peers: map[netip.AddrPort]*udpPeer{}}
	bound := local.LocalAddr().(*net.UDPAddr).AddrPort()
	c.Write(appendSocksAddr([]byte{0x05, repOK, 0x00}, bound))
	c.SetDeadline(time.Time{})

	stop := make(chan struct{})
	go func() { // the association lives as long as its TCP connection
		io.Copy(io.Discard, c)
		close(stop)
		a.close()
	}()
	go func() {
		t := time.NewTicker(udpPeerQuiet / 2)
		defer t.Stop()
		for {
			select {
			case <-stop:
				return
			case <-t.C:
				a.sweep(time.Now())
			}
		}
	}()
	a.fromClient()
}

func appendSocksAddr(p []byte, ap netip.AddrPort) []byte {
	if a := ap.Addr().Unmap(); a.Is4() {
		p = append(append(p, 0x01), a.AsSlice()...)
	} else {
		p = append(append(p, 0x04), a.AsSlice()...)
	}
	return binary.BigEndian.AppendUint16(p, ap.Port())
}

// parseSocksUDP splits a datagram into its destination (an address, or a name still to be resolved)
// and its data.
func parseSocksUDP(p []byte) (dst netip.AddrPort, name string, port uint16, data []byte, err error) {
	bad := errors.New("bad SOCKS5 datagram")
	if len(p) < 5 || p[0] != 0 || p[1] != 0 || p[2] != 0 { // p[2] is the fragment number: optional, not supported
		return dst, "", 0, nil, bad
	}
	n := 0
	rest := p[4:]
	switch p[3] {
	case 0x01:
		n = 4
	case 0x04:
		n = 16
	case 0x03:
		n = int(rest[0])
		rest = rest[1:]
		if n == 0 {
			return dst, "", 0, nil, bad
		}
	default:
		return dst, "", 0, nil, bad
	}
	if len(rest) < n+2 {
		return dst, "", 0, nil, bad
	}
	port = binary.BigEndian.Uint16(rest[n:])
	data = rest[n+2:]
	if p[3] == 0x03 {
		name = string(rest[:n])
		if ip, perr := netip.ParseAddr(name); perr == nil {
			return netip.AddrPortFrom(ip.Unmap(), port), "", port, data, nil
		}
		return dst, name, port, data, nil
	}
	ip, _ := netip.AddrFromSlice(rest[:n])
	return netip.AddrPortFrom(ip.Unmap(), port), "", port, data, nil
}

func (a *udpAssoc) fromClient() {
	buf := make([]byte, 64<<10)
	for {
		n, from, err := a.local.ReadFromUDPAddrPort(buf)
		if err != nil {
			if errors.Is(err, net.ErrClosed) {
				return
			}
			continue // Windows reports an earlier send's ICMP error here
		}
		from = netip.AddrPortFrom(from.Addr().Unmap(), from.Port())
		if from.Addr() != a.client.Addr() {
			continue
		}
		a.mu.Lock()
		if a.client.Port() == 0 { // the first datagram names the application's socket, the rest must match
			a.client, a.appPort = from, from.Port()
		}
		ours := from == a.client
		a.mu.Unlock()
		if !ours {
			continue
		}
		dst, name, port, data, err := parseSocksUDP(buf[:n])
		if err != nil || port == 0 {
			continue
		}
		if name == "" {
			a.send(dst, data)
			continue
		}
		data = append([]byte(nil), data...)
		select {
		case a.lookups <- struct{}{}:
			go func() {
				defer func() { <-a.lookups }()
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				if ips, err := Resolve(ctx, name); err == nil && len(ips) > 0 {
					a.send(netip.AddrPortFrom(ips[0], port), data)
				}
			}()
		default: // too many at once: UDP may drop
		}
	}
}

func (a *udpAssoc) send(dst netip.AddrPort, data []byte) {
	if dst.Addr().IsMulticast() || dst.Addr().IsUnspecified() {
		return
	}
	pc, key := a.route(dst, time.Now())
	if pc == nil {
		return
	}
	if _, err := pc.WriteTo(data, net.UDPAddrFromAddrPort(dst)); err != nil && key.sl != nil && classify(err).linkDown {
		a.b.S.Fail(key.sl, key.fam, a.b.FailCooldown) // the peer moves to another link with its next packet
	}
}

// route returns the socket for a peer, picking a link for a new one and for one whose link died.
func (a *udpAssoc) route(dst netip.AddrPort, now time.Time) (net.PacketConn, udpSockKey) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.closed {
		return nil, udpSockKey{}
	}
	fam := Fam4
	if dst.Addr().Is6() {
		fam = Fam6
	}
	p := a.peers[dst]
	if p != nil && p.key.sl != nil && now.Sub(p.checked) > time.Second {
		p.checked = now
		if !a.b.S.usable(p.key.sl, fam) {
			a.drop(p)
			delete(a.peers, dst)
			p = nil
		}
	}
	if p == nil {
		if len(a.peers) >= udpMaxPeers {
			return nil, udpSockKey{}
		}
		p = &udpPeer{key: udpSockKey{fam: fam}, checked: now}
		if !IsLocal(dst.Addr()) {
			if p.key.sl = a.b.S.AcquireUDP(fam, nil, a.appPort); p.key.sl == nil {
				return nil, udpSockKey{}
			}
			p.held = true
		}
		a.peers[dst] = p
	} else if !p.held && p.key.sl != nil {
		a.b.S.hold(p.key.sl, fam)
		p.held = true
	}
	p.last = now

	pc := a.socks[p.key]
	if pc == nil {
		var err error
		if p.key.sl != nil {
			pc, err = a.b.listenOn(context.Background(), p.key.sl, fam, a.appPort)
		} else {
			pc, err = net.ListenPacket([...]string{"udp4", "udp6"}[fam], ":0")
		}
		if err != nil {
			a.drop(p)
			delete(a.peers, dst)
			return nil, udpSockKey{}
		}
		a.socks[p.key] = pc
		go a.toClient(p.key, pc)
	}
	return pc, p.key
}

func (a *udpAssoc) drop(p *udpPeer) {
	if p.held {
		a.b.S.ReleaseFor(p.key.sl, p.key.fam)
		p.held = false
	}
}

func (a *udpAssoc) toClient(key udpSockKey, pc net.PacketConn) {
	const head = 3 + 1 + 16 + 2
	buf := make([]byte, head+64<<10)
	for {
		n, from, err := pc.ReadFrom(buf[head:])
		if err != nil {
			if errors.Is(err, net.ErrClosed) {
				return
			}
			if classify(err).linkDown {
				a.mu.Lock()
				if a.socks[key] == pc {
					delete(a.socks, key)
				}
				a.mu.Unlock()
				pc.Close()
				return
			}
			continue // an ICMP error about one peer must not end the others
		}
		src := from.(*net.UDPAddr).AddrPort()
		src = netip.AddrPortFrom(src.Addr().Unmap(), src.Port())
		a.mu.Lock()
		if p := a.peers[src]; p != nil && p.key == key {
			p.last = time.Now()
		}
		client := a.client
		a.mu.Unlock()
		hdr := appendSocksAddr(make([]byte, 3, head), src)
		start := head - len(hdr)
		copy(buf[start:], hdr)
		a.local.WriteToUDPAddrPort(buf[start:head+n], client)
	}
}

func (a *udpAssoc) sweep(now time.Time) {
	a.mu.Lock()
	defer a.mu.Unlock()
	for dst, p := range a.peers {
		idle := now.Sub(p.last)
		if idle > udpPeerQuiet {
			a.drop(p)
		}
		if idle > udpPeerIdle {
			delete(a.peers, dst)
		}
	}
}

func (a *udpAssoc) close() {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.closed = true
	a.local.Close()
	for _, p := range a.peers {
		a.drop(p)
	}
	for _, pc := range a.socks {
		pc.Close()
	}
	a.peers, a.socks = nil, nil
}
