// Package fetch downloads one file over several links at once. net-merge gives every connection to
// one link, so a single big file never gets faster than the best one; fetch asks the server for the
// file in pieces (HTTP Range) and takes the pieces over every link. It needs no server of its own.
package fetch

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"net-merge/internal/engine"
)

// Link is one way to the internet.
type Link struct {
	Name string
	Dial engine.DialFunc
}

type Options struct {
	URL       string
	Out       string // "" = the server's name for it, in the current folder; a folder = that name in it
	Force     bool   // replace an existing file
	SHA256    string // expected checksum in hex, "" = not checked
	PerLink   int    // connections per link, 0 = DefaultPerLink
	Links     func() []Link
	Progress  func(Progress) // called about once a second, may be nil
	UserAgent string
}

const (
	DefaultPerLink = 4
	MaxPerLink     = 16
)

type Progress struct {
	Done, Total int64            // Total is -1 when the server doesn't say
	Links       map[string]int64 // bytes received over each link in this run
}

type Result struct {
	Path   string
	Size   int64
	SHA256 string // of the finished file, when Options.SHA256 asked for a check
	Split  bool   // false: the server can't send parts of a file, so one link did it all
	Links  map[string]int64
}

// Variables so tests can shorten them.
var (
	minPiece     = int64(1 << 20)
	maxPiece     = int64(16 << 20)
	stallAfter   = 10 * time.Second // a connection that delivers nothing for this long is given up
	giveUpAfter  = 2 * time.Minute  // and the download, after this long without a byte from any link
	saveEvery    = 5 * time.Second
	retryWait    = time.Second
	maxRetryWait = 15 * time.Second
	rescanEvery  = time.Second
)

// errFinal marks an error no retry and no other link can fix.
type errFinal struct{ error }

func (e errFinal) Unwrap() error { return e.error }

func final(format string, a ...any) error { return errFinal{fmt.Errorf(format, a...)} }

// errStatus is an HTTP status that is not the file.
type errStatus struct {
	code  int
	after time.Duration
}

func (e errStatus) Error() string {
	return fmt.Sprintf("the server answered %d %s", e.code, http.StatusText(e.code))
}

func (e errStatus) busy() bool {
	return e.code == http.StatusTooManyRequests || e.code == http.StatusServiceUnavailable
}

// source is what every piece must agree on, or the file changed on the server in between.
type source struct {
	Size     int64  `json:"size"` // -1 = unknown
	ETag     string `json:"etag,omitempty"`
	Modified string `json:"modified,omitempty"`
	ranges   bool
	name     string
}

func (s source) same(o source) bool {
	return s.Size == o.Size && s.ETag == o.ETag && s.Modified == o.Modified
}

func Get(ctx context.Context, o Options) (Result, error) {
	u, err := url.Parse(o.URL)
	if err != nil {
		return Result{}, err
	}
	if (u.Scheme != "https" && u.Scheme != "http") || u.Host == "" {
		return Result{}, fmt.Errorf("%q is not an http or https address", o.URL)
	}
	if o.PerLink == 0 {
		o.PerLink = DefaultPerLink
	}
	if o.PerLink < 1 || o.PerLink > MaxPerLink {
		return Result{}, fmt.Errorf("connections per link must be 1 to %d", MaxPerLink)
	}
	o.SHA256 = strings.ToLower(strings.TrimSpace(o.SHA256))
	if b, err := hex.DecodeString(o.SHA256); err != nil || (len(b) != 0 && len(b) != sha256.Size) {
		return Result{}, errors.New("the SHA-256 checksum must be 64 hexadecimal digits")
	}

	src, body, first, err := open(ctx, o)
	if err != nil {
		return Result{}, err
	}
	if body != nil {
		defer body.Close()
	}
	dst, err := target(o, u, src)
	if err != nil {
		return Result{}, err
	}
	part := dst + ".part"
	res := Result{Path: dst, Split: src.ranges}
	if src.ranges {
		res.Links, err = split(ctx, o, src, part)
	} else {
		res.Links, err = stream(ctx, o, src, body, first, part)
	}
	if err != nil {
		return res, err
	}
	if o.SHA256 != "" {
		if res.SHA256, err = sum(part); err != nil {
			return res, err
		}
		if res.SHA256 != o.SHA256 {
			// Resuming a wrong file can only give the same wrong file.
			os.Remove(part)
			os.Remove(statePath(part))
			return res, fmt.Errorf("wrong checksum: got %s, want %s; the file was thrown away", res.SHA256, o.SHA256)
		}
	}
	if !o.Force { // it may have appeared while downloading
		if _, err := os.Lstat(dst); err == nil {
			return res, fmt.Errorf("%s exists now; the download is in %s", dst, part)
		}
	}
	if err := os.Rename(part, dst); err != nil {
		return res, err
	}
	os.Remove(statePath(part))
	if st, err := os.Stat(dst); err == nil {
		res.Size = st.Size()
	}
	return res, nil
}

func client(l Link) *http.Client {
	return &http.Client{
		Transport: &http.Transport{
			DialContext:           l.Dial,
			TLSHandshakeTimeout:   10 * time.Second,
			ResponseHeaderTimeout: 20 * time.Second,
			IdleConnTimeout:       30 * time.Second,
			DisableCompression:    true,
			Protocols:             http1(), // HTTP/2 would put every piece on one connection
		},
		CheckRedirect: func(r *http.Request, via []*http.Request) error {
			if len(via) >= 10 {
				return final("too many redirects")
			}
			if r.URL.Scheme != "https" && via[0].URL.Scheme == "https" {
				return final("refusing a redirect from https to %s", r.URL.Scheme)
			}
			return nil
		},
	}
}

func http1() *http.Protocols {
	p := new(http.Protocols)
	p.SetHTTP1(true)
	return p
}

func request(ctx context.Context, o Options, addr string, from, to int64) (*http.Request, error) {
	r, err := http.NewRequestWithContext(ctx, http.MethodGet, addr, nil)
	if err != nil {
		return nil, err
	}
	r.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", from, to))
	r.Header.Set("Accept-Encoding", "identity") // ranges of a compressed stream would not fit together
	r.Header.Set("User-Agent", cmp.Or(o.UserAgent, "net-merge"))
	return r, nil
}

// open asks for the first byte over every link and keeps the first good answer. If the server
// ignores the range, body is the whole file, coming over the returned link.
func open(ctx context.Context, o Options) (source, io.ReadCloser, string, error) {
	type answer struct {
		src    source
		resp   *http.Response
		link   string
		cancel context.CancelFunc
		err    error
	}
	links := o.Links()
	if len(links) == 0 {
		return source{}, nil, "", errors.New("no connection with internet found (try: net-merge list)")
	}
	ch := make(chan answer, len(links))
	for _, l := range links {
		cctx, cancel := context.WithCancel(ctx)
		go func() {
			a := answer{link: l.Name, cancel: cancel}
			var r *http.Request
			if r, a.err = request(cctx, o, o.URL, 0, 0); a.err == nil {
				if a.resp, a.err = client(l).Do(r); a.err == nil {
					a.src, a.err = describe(a.resp)
				}
			}
			ch <- a
		}()
	}
	var errs []error
	drop := func(a answer) {
		a.cancel()
		if a.resp != nil {
			a.resp.Body.Close()
		}
	}
	for i := range links {
		a := <-ch
		if a.err != nil {
			drop(a)
			errs = append(errs, fmt.Errorf("%s: %w", a.link, a.err))
			continue
		}
		go func() {
			for range len(links) - i - 1 {
				drop(<-ch)
			}
		}()
		if a.src.ranges {
			drop(a)
			return a.src, nil, a.link, nil
		}
		return a.src, cancelBody{a.resp.Body, a.cancel}, a.link, nil
	}
	return source{}, nil, "", errors.Join(errs...)
}

type cancelBody struct {
	io.ReadCloser
	cancel context.CancelFunc
}

func (b cancelBody) Close() error { b.cancel(); return b.ReadCloser.Close() }

// describe reads what a response to a range request says about the whole file.
func describe(resp *http.Response) (source, error) {
	s := source{Size: resp.ContentLength, ETag: resp.Header.Get("ETag"), Modified: resp.Header.Get("Last-Modified")}
	if _, p, err := mime.ParseMediaType(resp.Header.Get("Content-Disposition")); err == nil {
		s.name = p["filename"]
	}
	if s.name == "" {
		s.name = path.Base(resp.Request.URL.Path)
	}
	switch resp.StatusCode {
	case http.StatusOK:
		return s, nil
	case http.StatusPartialContent:
		_, _, total, ok := contentRange(resp)
		if ok && total > 0 && resp.Header.Get("Content-Encoding") == "" {
			s.Size, s.ranges = total, true
			return s, nil
		}
		return s, errors.New("the server sent a part of the file without saying which")
	case http.StatusRequestedRangeNotSatisfiable: // an empty file has no first byte
		if resp.Header.Get("Content-Range") == "bytes */0" {
			s.Size = 0
			resp.Body.Close()
			resp.Body = http.NoBody
			return s, nil
		}
	}
	return s, statusError(resp)
}

func statusError(resp *http.Response) error {
	e := errStatus{code: resp.StatusCode}
	if n, err := strconv.Atoi(resp.Header.Get("Retry-After")); err == nil && n > 0 {
		e.after = min(time.Duration(n)*time.Second, 30*time.Second)
	}
	return e
}

func contentRange(resp *http.Response) (from, to, total int64, ok bool) {
	n, err := fmt.Sscanf(resp.Header.Get("Content-Range"), "bytes %d-%d/%d", &from, &to, &total)
	return from, to, total, err == nil && n == 3
}

var (
	unsafeName = regexp.MustCompile(`[<>:"/\\|?*\x00-\x1f\x7f]`)
	deviceName = regexp.MustCompile(`(?i)^(con|prn|aux|nul|com\d|lpt\d)(\.|$)`)
)

// safeName turns a name chosen by the server into one that is only ever a plain file in the folder.
func safeName(s string) string {
	s = strings.ReplaceAll(s, `\`, "/")
	s = unsafeName.ReplaceAllString(path.Base(s), "_")
	s = strings.TrimRight(strings.TrimLeft(s, ". "), ". ")
	if len(s) > 200 {
		s = strings.ToValidUTF8(s[len(s)-200:], "") // the end has the extension
	}
	if s == "" || s == "_" {
		return "download"
	}
	if deviceName.MatchString(s) {
		return "_" + s
	}
	return s
}

func target(o Options, u *url.URL, src source) (string, error) {
	out := o.Out
	if st, err := os.Stat(out); out == "" || (err == nil && st.IsDir()) {
		out = filepath.Join(out, safeName(cmp.Or(src.name, path.Base(u.Path))))
	}
	st, err := os.Lstat(out)
	if err == nil && st.IsDir() {
		return "", fmt.Errorf("%s is a folder", out)
	}
	if err == nil && !o.Force {
		return "", fmt.Errorf("%s already exists (use -force to replace it)", out)
	}
	return out, nil
}

func sum(name string) (string, error) {
	f, err := os.Open(name)
	if err != nil {
		return "", err
	}
	defer f.Close()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

// tally counts bytes per link.
type tally struct {
	mu    sync.Mutex
	bytes map[string]int64
}

func (t *tally) add(link string, n int) {
	t.mu.Lock()
	t.bytes[link] += int64(n)
	t.mu.Unlock()
}

func (t *tally) snapshot() (map[string]int64, int64) {
	t.mu.Lock()
	defer t.mu.Unlock()
	out, all := make(map[string]int64, len(t.bytes)), int64(0)
	for k, v := range t.bytes {
		out[k] = v
		all += v
	}
	return out, all
}

// stream saves a file the server can only send whole. It can't be split or resumed.
func stream(ctx context.Context, o Options, src source, body io.Reader, link, part string) (map[string]int64, error) {
	os.Remove(statePath(part))
	f, err := os.Create(part)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	t := &tally{bytes: map[string]int64{}}
	dog := time.AfterFunc(giveUpAfter, func() {
		if c, ok := body.(io.Closer); ok {
			c.Close()
		}
	})
	defer dog.Stop()
	buf := make([]byte, 256<<10)
	last := time.Now()
	var done int64
	for {
		n, rerr := body.Read(buf)
		if n > 0 {
			dog.Reset(giveUpAfter)
			if _, err := f.Write(buf[:n]); err != nil {
				return nil, err
			}
			done += int64(n)
			t.add(link, n)
			if o.Progress != nil && time.Since(last) > time.Second {
				last = time.Now()
				by, _ := t.snapshot()
				o.Progress(Progress{Done: done, Total: src.Size, Links: by})
			}
		}
		if rerr == io.EOF {
			break
		}
		if rerr != nil {
			return nil, rerr
		}
	}
	if src.Size >= 0 && done != src.Size {
		return nil, fmt.Errorf("the download stopped at %d of %d bytes", done, src.Size)
	}
	by, _ := t.snapshot()
	return by, f.Close()
}

// span is the bytes [From, To).
type span struct {
	From int64 `json:"from"`
	To   int64 `json:"to"`
}

func cut(spans []span, size int64) []span {
	var out []span
	for _, s := range spans {
		for s.To-s.From > size {
			out = append(out, span{s.From, s.From + size})
			s.From += size
		}
		if s.To > s.From {
			out = append(out, s)
		}
	}
	slices.SortFunc(out, func(a, b span) int { return cmp.Compare(a.From, b.From) })
	return out
}
