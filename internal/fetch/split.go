package fetch

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"sync"
	"time"
)

func statePath(part string) string { return part + ".json" }

// saved is what is left to do, so that an interrupted download goes on where it stopped.
type saved struct {
	URL    string `json:"url"`
	Source source `json:"source"`
	Left   []span `json:"left"`
}

// job is one split download. Workers, PerLink of them on each link, pull pieces from todo, so a
// faster link simply takes more of them. At the end, a worker with nothing left to pull takes over
// part of the slowest running piece, so the last piece never waits for the slowest link.
type job struct {
	o     Options
	src   source
	f     *os.File
	part  string
	tally *tally
	stop  context.CancelCauseFunc

	mu      sync.Mutex
	todo    []span
	running map[*piece]struct{}
	workers map[string]int   // per link
	lost    map[string]error // the last error per link
	heard   time.Time        // when the last bytes came in
	changed chan struct{}    // closed and replaced when pieces come back or finish
}

// piece is a span being fetched. A thief may lower to while the worker runs.
type piece struct {
	span
	began  int64
	since  time.Time
	moved  time.Time // when its last bytes came in
	cancel context.CancelFunc
}

func (p *piece) rate(now time.Time) float64 {
	return float64(p.From-p.began) / max(now.Sub(p.since).Seconds(), 0.001)
}

func split(ctx context.Context, o Options, src source, part string) (map[string]int64, error) {
	left := []span{{0, src.Size}}
	flags := os.O_RDWR | os.O_CREATE
	if s, ok := load(part); ok && s.URL == o.URL && s.Source.same(src) && (src.ETag != "" || src.Modified != "") {
		left = s.Left
	} else {
		flags |= os.O_TRUNC
	}
	f, err := os.OpenFile(part, flags, 0o644)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	if err := f.Truncate(src.Size); err != nil {
		return nil, fmt.Errorf("no room for %d bytes: %w", src.Size, err)
	}
	size := src.Size / int64(max(1, len(o.Links()))*o.PerLink*8)
	size = min(max(size, minPiece), maxPiece)

	ctx, stop := context.WithCancelCause(ctx)
	defer stop(nil)
	j := &job{o: o, src: src, f: f, part: part, tally: &tally{bytes: map[string]int64{}}, stop: stop,
		todo: cut(left, size), running: map[*piece]struct{}{}, workers: map[string]int{},
		lost: map[string]error{}, heard: time.Now(), changed: make(chan struct{})}

	var wg sync.WaitGroup
	j.staff(ctx, &wg)
	tick := time.NewTicker(rescanEvery)
	defer tick.Stop()
	lastSave := time.Now()
	for ctx.Err() == nil && !j.finished() {
		j.mu.Lock()
		changed := j.changed
		j.mu.Unlock()
		select {
		case <-ctx.Done():
		case <-changed:
		case <-tick.C:
			j.staff(ctx, &wg) // a link plugged in, or back, joins in
			by, _ := j.tally.snapshot()
			if o.Progress != nil {
				o.Progress(Progress{Done: src.Size - j.missing(), Total: src.Size, Links: by})
			}
			if time.Since(lastSave) >= saveEvery {
				if err := j.save(); err != nil {
					stop(errFinal{err})
				}
				lastSave = time.Now()
			}
			j.mu.Lock()
			quiet, why := time.Since(j.heard), j.why()
			j.mu.Unlock()
			if quiet > giveUpAfter {
				stop(fmt.Errorf("nothing received for %s (%w); run the same command again to go on", giveUpAfter, why))
			}
		}
	}
	err = context.Cause(ctx)
	if j.finished() {
		err = nil
	}
	stop(nil)
	wg.Wait()
	by, _ := j.tally.snapshot()
	if err != nil {
		return by, errors.Join(err, j.save())
	}
	if err := f.Sync(); err != nil {
		return by, err
	}
	return by, f.Close()
}

func load(part string) (s saved, ok bool) {
	b, err := os.ReadFile(statePath(part))
	if err != nil || json.Unmarshal(b, &s) != nil {
		return s, false
	}
	st, err := os.Stat(part)
	if err != nil || st.Size() != s.Source.Size {
		return s, false
	}
	for _, sp := range s.Left {
		if sp.From < 0 || sp.To > s.Source.Size || sp.From > sp.To {
			return s, false
		}
	}
	return s, true
}

// save records what is left. The data goes to disk first, so the record never claims bytes that a
// power cut lost.
func (j *job) save() error {
	j.mu.Lock()
	s := saved{URL: j.o.URL, Source: j.src, Left: append([]span(nil), j.todo...)}
	for p := range j.running {
		s.Left = append(s.Left, p.span)
	}
	j.mu.Unlock()
	s.Left = cut(s.Left, j.src.Size)
	if err := j.f.Sync(); err != nil {
		return err
	}
	b, err := json.Marshal(s)
	if err != nil {
		return err
	}
	tmp := statePath(j.part) + ".tmp"
	if err := os.WriteFile(tmp, b, 0o600); err != nil { // 0600: the address may hold a private token
		return err
	}
	return os.Rename(tmp, statePath(j.part))
}

func (j *job) finished() bool {
	j.mu.Lock()
	defer j.mu.Unlock()
	return len(j.todo) == 0 && len(j.running) == 0
}

func (j *job) missing() (n int64) {
	j.mu.Lock()
	defer j.mu.Unlock()
	for _, s := range j.todo {
		n += s.To - s.From
	}
	for p := range j.running {
		n += p.To - p.From
	}
	return n
}

// why joins the last error of each link. The caller holds j.mu.
func (j *job) why() error {
	var errs []error
	for name, err := range j.lost {
		errs = append(errs, fmt.Errorf("%s: %w", name, err))
	}
	if len(errs) == 0 {
		return errors.New("no link has internet")
	}
	return errors.Join(errs...)
}

// notify wakes whoever waits for pieces. The caller holds j.mu.
func (j *job) notify() {
	close(j.changed)
	j.changed = make(chan struct{})
}

// staff starts workers for links that have none.
func (j *job) staff(ctx context.Context, wg *sync.WaitGroup) {
	for _, l := range j.o.Links() {
		j.mu.Lock()
		n := j.workers[l.Name]
		if n == 0 {
			j.workers[l.Name] = j.o.PerLink
		}
		j.mu.Unlock()
		if n > 0 {
			continue
		}
		for range j.o.PerLink {
			wg.Add(1)
			go func() {
				defer wg.Done()
				j.work(ctx, l)
			}()
		}
	}
}

// leave ends one worker. With spare, only if its link has others.
func (j *job) leave(link string, spare bool) bool {
	j.mu.Lock()
	defer j.mu.Unlock()
	if spare && j.workers[link] <= 1 {
		return false
	}
	j.workers[link]--
	return true
}

func (j *job) work(ctx context.Context, l Link) {
	c := client(l)
	defer c.CloseIdleConnections()
	addr := j.o.URL // after a redirect, where this link was sent
	wait := retryWait
	for {
		p, pctx := j.take(ctx)
		if p == nil {
			j.leave(l.Name, false)
			return
		}
		err := j.fetch(pctx, c, l, &addr, p)
		got := j.done(p)
		if ctx.Err() != nil {
			j.leave(l.Name, false)
			return
		}
		if err == nil {
			wait = retryWait
			continue
		}
		var fatal errFinal
		if errors.As(err, &fatal) {
			j.stop(fatal)
			j.leave(l.Name, false)
			return
		}
		j.mu.Lock()
		j.lost[l.Name] = err
		j.mu.Unlock()
		addr = j.o.URL // a signed address may have run out, or be tied to another link's IP
		pause := wait
		var st errStatus
		if errors.As(err, &st) {
			if st.busy() && j.leave(l.Name, true) {
				return // the server wants fewer connections from this address
			}
			pause = max(pause, st.after)
		}
		if got > 0 {
			wait = retryWait
		} else {
			wait = min(wait*2, maxRetryWait)
		}
		select {
		case <-ctx.Done():
		case <-time.After(pause):
		}
	}
}

// take returns the next piece, waiting while the others finish theirs. nil means the end.
func (j *job) take(ctx context.Context) (*piece, context.Context) {
	for ctx.Err() == nil {
		j.mu.Lock()
		if len(j.todo) == 0 && len(j.running) == 0 {
			j.mu.Unlock()
			return nil, nil
		}
		var s span
		if len(j.todo) > 0 {
			s, j.todo = j.todo[0], j.todo[1:]
		} else {
			s = j.steal(time.Now())
		}
		if s.To > s.From {
			pctx, cancel := context.WithCancel(ctx)
			p := &piece{span: s, began: s.From, since: time.Now(), moved: time.Now(), cancel: cancel}
			j.running[p] = struct{}{}
			j.mu.Unlock()
			return p, pctx
		}
		changed := j.changed
		j.mu.Unlock()
		select {
		case <-ctx.Done():
		case <-changed:
		case <-time.After(250 * time.Millisecond): // a running piece may have become slow
		}
	}
	return nil, nil
}

const (
	stealAfter = time.Second // leave a piece alone while it is new or about to end
	stealMin   = 64 << 10
	stuckAfter = 3 * time.Second
)

// steal takes the second half of the running piece that would end last, or all that is left of one
// that has stopped moving. The caller holds j.mu.
func (j *job) steal(now time.Time) (s span) {
	var slow *piece
	var slowEnd float64
	for p := range j.running {
		if p.To > p.From && now.Sub(p.moved) > stuckAfter {
			s = p.span
			p.To = p.From
			p.cancel()
			return s
		}
		if now.Sub(p.since) < stealAfter || p.To-p.From < stealMin {
			continue
		}
		if end := float64(p.To-p.From) / max(p.rate(now), 1); end > slowEnd {
			slow, slowEnd = p, end
		}
	}
	if slow == nil || slowEnd < stealAfter.Seconds() {
		return s
	}
	s = span{slow.From + (slow.To-slow.From)/2, slow.To}
	slow.To = s.From
	return s
}

// done takes a piece off the running list, puts back what it didn't fetch, and returns what it did.
func (j *job) done(p *piece) int64 {
	p.cancel()
	j.mu.Lock()
	defer j.mu.Unlock()
	delete(j.running, p)
	if p.From < p.To {
		j.todo = append([]span{p.span}, j.todo...)
	}
	j.notify()
	return p.From - p.began
}

func (j *job) fetch(ctx context.Context, c *http.Client, l Link, addr *string, p *piece) error {
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	j.mu.Lock()
	want := p.span
	j.mu.Unlock()
	if want.From >= want.To {
		return nil
	}
	r, err := request(ctx, j.o, *addr, want.From, want.To-1)
	if err != nil {
		return err
	}
	resp, err := c.Do(r)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusOK {
		return errors.New("the server sent the whole file instead of a part")
	}
	if resp.StatusCode != http.StatusPartialContent {
		return statusError(resp)
	}
	got, err := describe(resp)
	if err != nil {
		return err
	}
	if from, _, _, _ := contentRange(resp); from != want.From {
		return errors.New("the server sent another part than the one asked for")
	}
	if !got.same(j.src) {
		return final("the file changed on the server during the download (or its mirrors differ); start again")
	}
	*addr = resp.Request.URL.String()

	stalled := time.AfterFunc(stallAfter, func() { cancel(fmt.Errorf("no data for %s", stallAfter)) })
	defer stalled.Stop()
	buf := make([]byte, 128<<10)
	at := want.From
	for {
		n, rerr := resp.Body.Read(buf)
		if n > 0 {
			stalled.Reset(stallAfter)
			// Write before counting: what save records as done must be in the file. Where a thief has
			// taken over, both write the same bytes.
			if _, err := j.f.WriteAt(buf[:min(int64(n), want.To-at)], at); err != nil {
				return errFinal{err}
			}
			at += int64(n)
			j.tally.add(l.Name, n)
			j.mu.Lock()
			j.heard = time.Now()
			p.moved = j.heard
			p.From = min(at, p.To)
			end := p.From >= p.To
			j.mu.Unlock()
			if end {
				if rerr == nil && at == want.To { // read the end, so the connection can be used again
					io.CopyN(io.Discard, resp.Body, 1)
				}
				return nil
			}
		}
		if rerr != nil {
			if cause := context.Cause(ctx); cause != nil {
				return cause
			}
			if rerr == io.EOF {
				return io.ErrUnexpectedEOF
			}
			return rerr
		}
	}
}
