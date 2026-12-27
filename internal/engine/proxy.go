package engine

import (
	"bufio"
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httputil"
	"strconv"
	"sync"
	"time"
)

// ServeSocks5 serves the local proxy: SOCKS5 and HTTP on the same port, told apart by the first
// byte. SOCKS5 suits torrent clients (TCP and UDP); HTTP suits what only knows HTTPS_PROXY, such as
// curl, pip, git or aria2.
func ServeSocks5(ln net.Listener, b *Balancer) error {
	web := &connQueue{addr: ln.Addr(), ch: make(chan net.Conn), done: make(chan struct{})}
	defer web.Close()
	srv := &http.Server{Handler: b.httpProxy(), ReadHeaderTimeout: 15 * time.Second, IdleTimeout: 2 * time.Minute}
	go srv.Serve(web)
	for {
		c, err := ln.Accept()
		if err != nil {
			return err
		}
		go func() {
			c.SetReadDeadline(time.Now().Add(15 * time.Second))
			pc := &peekedConn{Conn: c, r: bufio.NewReaderSize(c, 4096)}
			first, err := pc.r.Peek(1)
			if err != nil {
				c.Close()
				return
			}
			c.SetReadDeadline(time.Time{})
			if first[0] == 0x05 {
				b.handleSocks5(pc)
				return
			}
			web.push(pc)
		}()
	}
}

// peekedConn is a conn whose first bytes are already in r.
type peekedConn struct {
	net.Conn
	r *bufio.Reader
}

func (c *peekedConn) Read(p []byte) (int, error) { return c.r.Read(p) }

func (c *peekedConn) CloseWrite() error {
	if cw, ok := c.Conn.(interface{ CloseWrite() error }); ok {
		return cw.CloseWrite()
	}
	return c.Conn.Close()
}

// connQueue hands already accepted conns to http.Server.
type connQueue struct {
	addr net.Addr
	ch   chan net.Conn
	done chan struct{}
	once sync.Once
}

func (q *connQueue) push(c net.Conn) {
	select {
	case q.ch <- c:
	case <-q.done:
		c.Close()
	}
}

func (q *connQueue) Accept() (net.Conn, error) {
	select {
	case c := <-q.ch:
		return c, nil
	case <-q.done:
		return nil, net.ErrClosed
	}
}
func (q *connQueue) Close() error   { q.once.Do(func() { close(q.done) }); return nil }
func (q *connQueue) Addr() net.Addr { return q.addr }

func (b *Balancer) httpProxy() http.Handler {
	fwd := &httputil.ReverseProxy{
		Rewrite:       func(r *httputil.ProxyRequest) { r.Out.Host = r.In.Host },
		FlushInterval: -1,
		Transport: &http.Transport{
			DisableCompression: true,
			IdleConnTimeout:    30 * time.Second,
			DialContext: func(ctx context.Context, _, addr string) (net.Conn, error) {
				host, port, err := splitTarget(addr)
				if err != nil {
					return nil, err
				}
				c, sl, f, err := b.dialTarget(ctx, host, port)
				if err != nil || sl == nil {
					return c, err
				}
				return &slotConn{TCPConn: c.(*net.TCPConn), sl: sl, fam: f, s: b.S, activity: b.S.track(sl, f)}, nil
			},
		},
		ErrorHandler: func(w http.ResponseWriter, _ *http.Request, err error) {
			http.Error(w, "net-merge: "+err.Error(), http.StatusBadGateway)
		},
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodConnect:
			b.handleConnect(w, r)
		case r.URL.Scheme == "http" && r.URL.Host != "":
			fwd.ServeHTTP(w, r)
		default: // a web page's script calling 127.0.0.1 lands here: only a proxy client names a whole URL
			http.Error(w, "net-merge: this is a proxy, not a web server", http.StatusBadRequest)
		}
	})
}

func splitTarget(hostport string) (string, int, error) {
	host, p, err := net.SplitHostPort(hostport)
	if err != nil {
		return "", 0, err
	}
	port, err := strconv.ParseUint(p, 10, 16)
	if err != nil || port == 0 || host == "" {
		return "", 0, errors.New("bad address " + strconv.Quote(hostport))
	}
	return host, int(port), nil
}

func (b *Balancer) handleConnect(w http.ResponseWriter, r *http.Request) {
	host, port, err := splitTarget(r.Host)
	if err != nil {
		http.Error(w, "net-merge: "+err.Error(), http.StatusBadRequest)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), dialBudget)
	defer cancel()
	up, sl, f, err := b.dialTarget(ctx, host, port)
	if err != nil {
		http.Error(w, "net-merge: "+err.Error(), http.StatusBadGateway)
		return
	}
	c, rw, err := w.(http.Hijacker).Hijack()
	if err != nil {
		if sl != nil {
			b.S.ReleaseFor(sl, f)
		}
		up.Close()
		return
	}
	c.SetDeadline(time.Time{})
	client := &peekedConn{Conn: c, r: rw.Reader} // rw may already hold the client's first bytes
	if _, err := c.Write([]byte("HTTP/1.1 200 Connection established\r\n\r\n")); err != nil {
		c.Close() // relay sees it and cleans up
	}
	b.relay(client, up, sl, f)
}
