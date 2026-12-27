package engine

import (
	"bufio"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"net-merge/internal/nics"
)

func twoNics() []nics.Nic {
	return []nics.Nic{nic("nic-a", "127.0.0.2", 1), nic("nic-b", "127.0.0.3", 1)}
}

func TestHTTPProxySplitsAcrossNics(t *testing.T) {
	for _, tls := range []bool{false, true} { // absolute-form requests, then CONNECT
		h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			host, _, _ := net.SplitHostPort(r.RemoteAddr)
			if r.Header.Get("X-Forwarded-For") != "" {
				t.Error("the proxy told the server about the client")
			}
			fmt.Fprint(w, host)
		})
		srv := httptest.NewUnstartedServer(h)
		if tls {
			srv.StartTLS()
		} else {
			srv.Start()
		}
		_, proxy := startProxy(t, twoNics())
		seen := map[string]int{}
		for range 6 {
			tr := srv.Client().Transport.(*http.Transport).Clone()
			tr.Proxy = http.ProxyURL(&url.URL{Scheme: "http", Host: proxy})
			resp, err := (&http.Client{Transport: tr, Timeout: 5 * time.Second}).Get(srv.URL)
			if err != nil {
				t.Fatal(err)
			}
			b, _ := io.ReadAll(resp.Body)
			resp.Body.Close()
			seen[string(b)]++
			if tls {
				defer tr.CloseIdleConnections()
			}
		}
		if tls && (seen["127.0.0.2"] != 3 || seen["127.0.0.3"] != 3) {
			t.Errorf("tls=%v: want 3/3, got %v", tls, seen)
		}
		for ip := range seen {
			if ip != "127.0.0.2" && ip != "127.0.0.3" {
				t.Errorf("tls=%v: went around the adapters: %v", tls, seen)
			}
		}
		srv.Close()
	}
}

// A script in a web page can reach 127.0.0.1 but can't name a whole URL in its request line.
func TestHTTPProxyRefusesOrdinaryRequests(t *testing.T) {
	_, proxy := startProxy(t, twoNics())
	resp, err := http.Get("http://" + proxy + "/")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("got %s, want 400", resp.Status)
	}
}

func TestConnectKeepsEarlyBytes(t *testing.T) {
	port := startTarget(t)
	_, proxy := startProxy(t, twoNics())
	c, err := net.Dial("tcp4", proxy)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	c.SetDeadline(time.Now().Add(5 * time.Second))
	fmt.Fprintf(c, "CONNECT 127.0.0.1:%d HTTP/1.1\r\nHost: x\r\n\r\nearly\n", port)
	r := bufio.NewReader(c)
	var got []string
	for range 4 {
		l, err := r.ReadString('\n')
		if err != nil {
			t.Fatal(err, got)
		}
		got = append(got, strings.TrimSpace(l))
	}
	if !strings.Contains(got[0], "200") || got[3] != "early" {
		t.Fatalf("got %q", got)
	}
}
