package engine

import (
	"io"
	"net"
	"net/netip"
	"testing"
	"time"
)

// udpEcho answers each datagram with the address it came from.
func udpEcho(t *testing.T) netip.AddrPort {
	t.Helper()
	pc, err := net.ListenPacket("udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { pc.Close() })
	go func() {
		buf := make([]byte, 2048)
		for {
			_, from, err := pc.ReadFrom(buf)
			if err != nil {
				return
			}
			pc.WriteTo([]byte(from.String()), from)
		}
	}()
	return pc.LocalAddr().(*net.UDPAddr).AddrPort()
}

type udpClient struct {
	ctl   net.Conn
	pc    *net.UDPConn
	relay netip.AddrPort
}

func associate(t *testing.T, proxy string) *udpClient {
	t.Helper()
	ctl, err := net.Dial("tcp4", proxy)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ctl.Close() })
	ctl.SetReadDeadline(time.Now().Add(5 * time.Second))
	ctl.Write([]byte{5, 1, 0, 5, 3, 0, 1, 0, 0, 0, 0, 0, 0})
	rep := make([]byte, 12)
	if _, err := io.ReadFull(ctl, rep); err != nil || rep[3] != repOK || rep[5] != 1 {
		t.Fatalf("associate: %v %v", rep, err)
	}
	pc, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { pc.Close() })
	return &udpClient{ctl, pc, netip.AddrPortFrom(netip.AddrFrom4([4]byte(rep[6:10])), uint16(rep[10])<<8|uint16(rep[11]))}
}

func (u *udpClient) ask(t *testing.T, dst netip.AddrPort) string {
	t.Helper()
	u.pc.WriteToUDPAddrPort(append(appendSocksAddr([]byte{0, 0, 0}, dst), "hi"...), u.relay)
	u.pc.SetReadDeadline(time.Now().Add(3 * time.Second))
	buf := make([]byte, 2048)
	n, err := u.pc.Read(buf)
	if err != nil {
		t.Fatal(err)
	}
	src, _, _, data, err := parseSocksUDP(buf[:n])
	if err != nil || src != dst {
		t.Fatalf("answer names %v, want %v (%v)", src, dst, err)
	}
	host, _, _ := net.SplitHostPort(string(data))
	return host
}

func TestUDPAssociateSpreadsPeersAndKeepsEachOnOneLink(t *testing.T) {
	s, proxy := startProxy(t, twoNics())
	u := associate(t, proxy)
	seen := map[string]int{}
	for range 10 {
		peer := udpEcho(t)
		first := u.ask(t, peer)
		seen[first]++
		for range 3 {
			if again := u.ask(t, peer); again != first {
				t.Fatalf("a peer moved from %s to %s", first, again)
			}
		}
	}
	if seen["127.0.0.2"] != 5 || seen["127.0.0.3"] != 5 {
		t.Errorf("want 5/5, got %v", seen)
	}
	u.ctl.Close()
	for range 100 { // everything is given back when the TCP connection ends
		n := int64(0)
		for _, st := range s.Snapshot() {
			n += st.Active
		}
		if n == 0 {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Error("flows still counted after the association ended")
}

func TestUDPPeerMovesWhenItsLinkDies(t *testing.T) {
	s, proxy := startProxy(t, twoNics())
	u := associate(t, proxy)
	peer := udpEcho(t)
	first := u.ask(t, peer)
	for _, sl := range s.slots {
		if sl.ip(Fam4).String() == first {
			s.Fail(sl, Fam4, time.Minute)
		}
	}
	time.Sleep(1100 * time.Millisecond) // a link's health is looked at once a second per peer
	if again := u.ask(t, peer); again == first {
		t.Fatalf("peer stayed on the dead link %s", first)
	}
}

func TestUDPAssociateIgnoresStrangers(t *testing.T) {
	_, proxy := startProxy(t, twoNics())
	u := associate(t, proxy)
	peer := udpEcho(t)
	u.ask(t, peer)
	other := *u
	other.pc, _ = net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	defer other.pc.Close()
	other.pc.WriteToUDPAddrPort(append(appendSocksAddr([]byte{0, 0, 0}, peer), 'x'), u.relay)
	other.pc.SetReadDeadline(time.Now().Add(300 * time.Millisecond))
	u.pc.SetReadDeadline(time.Now().Add(300 * time.Millisecond))
	if n, err := other.pc.Read(make([]byte, 100)); err == nil {
		t.Errorf("another program got %d bytes through the association", n)
	}
	if n, err := u.pc.Read(make([]byte, 100)); err == nil {
		t.Errorf("another program's datagram was relayed (%d bytes back)", n)
	}
}

func FuzzParseSocksUDP(f *testing.F) {
	f.Add([]byte{0, 0, 0, 1, 1, 2, 3, 4, 0, 80, 'x'})
	f.Add([]byte{0, 0, 0, 3, 1, 'a', 0, 80})
	f.Fuzz(func(t *testing.T, p []byte) { parseSocksUDP(p) })
}
