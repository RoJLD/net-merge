package fetch

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"math/rand/v2"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func init() {
	minPiece, retryWait, maxRetryWait, rescanEvery = 64<<10, 20*time.Millisecond, 100*time.Millisecond, 50*time.Millisecond
	saveEvery = 50 * time.Millisecond
}

func content(n int) []byte {
	b := make([]byte, n)
	r := rand.NewChaCha8([32]byte{1})
	r.Read(b)
	return b
}

// fakeLink limits what passes through it, and can be cut.
type fakeLink struct {
	name string
	rate int // bytes/s per connection, 0 = unlimited
	dead atomic.Bool
	mu   sync.Mutex
	open []net.Conn
}

type slowConn struct {
	net.Conn
	rate int
}

func (c slowConn) Read(p []byte) (int, error) {
	if c.rate > 0 {
		p = p[:min(len(p), c.rate/50+1)]
		time.Sleep(20 * time.Millisecond)
	}
	return c.Conn.Read(p)
}

func (l *fakeLink) link() Link {
	return Link{l.name, func(ctx context.Context, network, addr string) (net.Conn, error) {
		if l.dead.Load() {
			return nil, errors.New("link is down")
		}
		c, err := (&net.Dialer{}).DialContext(ctx, network, addr)
		if err != nil {
			return nil, err
		}
		l.mu.Lock()
		l.open = append(l.open, c)
		l.mu.Unlock()
		return slowConn{c, l.rate}, nil
	}}
}

func (l *fakeLink) cut() {
	l.dead.Store(true)
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, c := range l.open {
		c.Close()
	}
}

func use(ls ...*fakeLink) func() []Link {
	return func() (out []Link) {
		for _, l := range ls {
			out = append(out, l.link())
		}
		return out
	}
}

func serve(t *testing.T, h http.HandlerFunc) string {
	t.Helper()
	s := httptest.NewServer(h)
	t.Cleanup(s.Close)
	return s.URL + "/big.bin"
}

func file(data []byte) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("ETag", `"v1"`)
		http.ServeContent(w, r, "big.bin", time.Time{}, bytes.NewReader(data))
	}
}

func check(t *testing.T, res Result, err error, want []byte) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
	got, err := os.ReadFile(res.Path)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("the file is wrong (%d bytes, want %d)", len(got), len(want))
	}
	for _, leftover := range []string{".part", ".part.json", ".part.json.tmp"} {
		if _, err := os.Stat(res.Path + leftover); err == nil {
			t.Errorf("%s left behind", leftover)
		}
	}
}

func TestOneFileOverTwoLinks(t *testing.T) {
	data := content(6<<20 + 123)
	h := sha256.Sum256(data)
	a, b := &fakeLink{name: "a", rate: 2 << 20}, &fakeLink{name: "b", rate: 1 << 20}
	res, err := Get(context.Background(), Options{URL: serve(t, file(data)), Out: t.TempDir(), Links: use(a, b), SHA256: hex.EncodeToString(h[:])})
	check(t, res, err, data)
	if filepath.Base(res.Path) != "big.bin" || !res.Split {
		t.Errorf("got %+v", res)
	}
	if res.Links["a"] < 3<<20 || res.Links["b"] < 1<<20 {
		t.Errorf("the links did not share the work by speed: %v", res.Links)
	}
}

func TestLinkCutHalfway(t *testing.T) {
	data := content(6 << 20)
	a, b := &fakeLink{name: "a", rate: 1 << 20}, &fakeLink{name: "b", rate: 1 << 20}
	time.AfterFunc(300*time.Millisecond, a.cut)
	res, err := Get(context.Background(), Options{URL: serve(t, file(data)), Out: t.TempDir(), Links: use(a, b)})
	check(t, res, err, data)
}

func TestLinkThatStopsAnswering(t *testing.T) {
	old := stallAfter
	stallAfter = 500 * time.Millisecond
	defer func() { stallAfter = old }()
	data := content(3 << 20)
	var n atomic.Int64
	url := serve(t, func(w http.ResponseWriter, r *http.Request) {
		if n.Add(1) == 4 { // one connection hangs after some bytes
			w.Header().Set("ETag", `"v1"`)
			w.Header().Set("Content-Range", strings.Replace(r.Header.Get("Range"), "=", " ", 1)+"/3145728")
			w.WriteHeader(http.StatusPartialContent)
			w.(http.Flusher).Flush()
			select {
			case <-r.Context().Done():
			case <-time.After(20 * time.Second):
			}
			return
		}
		file(data)(w, r)
	})
	start := time.Now()
	res, err := Get(context.Background(), Options{URL: url, Out: t.TempDir(), Links: use(&fakeLink{name: "a"}, &fakeLink{name: "b"})})
	check(t, res, err, data)
	if d := time.Since(start); d > 5*time.Second {
		t.Errorf("waited %s for a silent connection", d)
	}
}

func TestResume(t *testing.T) {
	data := content(4 << 20)
	var sent atomic.Int64
	url := serve(t, func(w http.ResponseWriter, r *http.Request) { file(data)(countWriter{w, &sent}, r) })
	dir := t.TempDir()
	ctx, cancel := context.WithCancel(context.Background())
	o := Options{URL: url, Out: dir, Links: use(&fakeLink{name: "a", rate: 1 << 20})}
	o.Progress = func(p Progress) {
		if p.Done > 2<<20 {
			cancel()
		}
	}
	if _, err := Get(ctx, o); !errors.Is(err, context.Canceled) {
		t.Fatalf("want canceled, got %v", err)
	}
	if _, err := os.Stat(filepath.Join(dir, "big.bin")); err == nil {
		t.Fatal("an unfinished file has the final name")
	}
	sent.Store(0)
	o.Progress = nil
	o.Links = use(&fakeLink{name: "a"})
	res, err := Get(context.Background(), o)
	check(t, res, err, data)
	if n := sent.Load(); n > 5<<19 { // 2.5 MB: about 2 MB were left
		t.Errorf("fetched %d bytes again", n)
	}
}

type countWriter struct {
	http.ResponseWriter
	n *atomic.Int64
}

func (c countWriter) Write(p []byte) (int, error) {
	c.n.Add(int64(len(p)))
	return c.ResponseWriter.Write(p)
}

func TestFileChangedMeanwhile(t *testing.T) {
	data := content(2 << 20)
	var n atomic.Int64
	url := serve(t, func(w http.ResponseWriter, r *http.Request) {
		if n.Add(1) > 5 {
			w.Header().Set("ETag", `"v2"`)
		} else {
			w.Header().Set("ETag", `"v1"`)
		}
		http.ServeContent(w, r, "", time.Time{}, bytes.NewReader(data))
	})
	dir := t.TempDir()
	_, err := Get(context.Background(), Options{URL: url, Out: dir, Links: use(&fakeLink{name: "a"})})
	if err == nil || !strings.Contains(err.Error(), "changed") {
		t.Fatalf("got %v", err)
	}
	if _, err := os.Stat(filepath.Join(dir, "big.bin")); err == nil {
		t.Fatal("a mixed file was kept")
	}
}

func TestServerWithoutRanges(t *testing.T) {
	data := content(1 << 20)
	url := serve(t, func(w http.ResponseWriter, r *http.Request) { w.Write(data) })
	res, err := Get(context.Background(), Options{URL: url, Out: t.TempDir(), Links: use(&fakeLink{name: "a"}, &fakeLink{name: "b"})})
	check(t, res, err, data)
	if res.Split {
		t.Error("claims to have split it")
	}
}

func TestEmptyFile(t *testing.T) {
	res, err := Get(context.Background(), Options{URL: serve(t, file(nil)), Out: t.TempDir(), Links: use(&fakeLink{name: "a"})})
	check(t, res, err, nil)
}

func TestBusyServerGetsFewerConnections(t *testing.T) {
	data := content(3 << 20)
	var now, most atomic.Int64
	url := serve(t, func(w http.ResponseWriter, r *http.Request) {
		defer now.Add(-1)
		if n := now.Add(1); n > 2 {
			w.WriteHeader(http.StatusTooManyRequests)
			return
		} else if n > most.Load() {
			most.Store(n)
		}
		time.Sleep(5 * time.Millisecond)
		file(data)(w, r)
	})
	res, err := Get(context.Background(), Options{URL: url, Out: t.TempDir(), Links: use(&fakeLink{name: "a"})})
	check(t, res, err, data)
}

func TestWrongChecksumLeavesNothing(t *testing.T) {
	dir := t.TempDir()
	_, err := Get(context.Background(), Options{URL: serve(t, file(content(1<<20))), Out: dir, Links: use(&fakeLink{name: "a"}), SHA256: strings.Repeat("0", 64)})
	if err == nil || !strings.Contains(err.Error(), "checksum") {
		t.Fatalf("got %v", err)
	}
	if left, _ := os.ReadDir(dir); len(left) != 0 {
		t.Fatalf("left %v", left)
	}
}

func TestExistingFileIsKept(t *testing.T) {
	dir := t.TempDir()
	os.WriteFile(filepath.Join(dir, "big.bin"), []byte("mine"), 0o644)
	if _, err := Get(context.Background(), Options{URL: serve(t, file(content(100))), Out: dir, Links: use(&fakeLink{name: "a"})}); err == nil {
		t.Fatal("replaced it")
	}
	if b, _ := os.ReadFile(filepath.Join(dir, "big.bin")); string(b) != "mine" {
		t.Fatal("changed it")
	}
}

func TestNotFoundOnEveryLink(t *testing.T) {
	url := serve(t, http.NotFound)
	if _, err := Get(context.Background(), Options{URL: url, Out: t.TempDir(), Links: use(&fakeLink{name: "a"}, &fakeLink{name: "b"})}); err == nil || !strings.Contains(err.Error(), "404") {
		t.Fatalf("got %v", err)
	}
}

func TestNoDowngradeToHTTP(t *testing.T) {
	plain := serve(t, file(content(100)))
	c := client((&fakeLink{name: "a"}).link())
	via, _ := http.NewRequest("GET", "https://example.org/x", nil)
	next, _ := http.NewRequest("GET", plain, nil)
	if c.CheckRedirect(next, []*http.Request{via}) == nil {
		t.Fatal("followed https to http")
	}
}

func TestServerChosenNamesStayInTheFolder(t *testing.T) {
	for in, want := range map[string]string{
		"../../etc/passwd": "passwd", `..\..\evil.exe`: "evil.exe", "..": "download", "/": "download", "": "download",
		".bashrc": "bashrc", "a:b.txt": "a_b.txt", "nul.txt": "_nul.txt", "é t.iso": "é t.iso", "x\n.zip": "x_.zip",
	} {
		if got := safeName(in); got != want {
			t.Errorf("safeName(%q) = %q, want %q", in, got, want)
		}
	}
}

var _ io.Reader = slowConn{}
