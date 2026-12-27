package main

import (
	"context"
	"flag"
	"fmt"
	"net/url"
	"os"
	"os/signal"
	"sort"
	"strings"
	"syscall"
	"time"

	"net-merge/internal/engine"
	"net-merge/internal/fetch"
	"net-merge/internal/logx"
)

// cmdGet downloads one file over every adapter. The path of the finished file is the only thing on
// standard output, so a script can use it.
func cmdGet(args []string) {
	fs := flag.NewFlagSet("get", flag.ExitOnError)
	var c common
	c.register(fs)
	var o fetch.Options
	fs.StringVar(&o.Out, "o", "", "where to save it: a file or a folder (default: the server's name for it, here)")
	fs.StringVar(&o.SHA256, "sha256", "", "expected SHA-256; a file that doesn't match is thrown away")
	fs.IntVar(&o.PerLink, "c", fetch.DefaultPerLink, fmt.Sprintf("connections per adapter, 1 to %d", fetch.MaxPerLink))
	fs.BoolVar(&o.Force, "force", false, "replace an existing file")
	quiet := fs.Bool("q", false, "no progress line")
	fs.Usage = func() {
		fmt.Fprintln(fs.Output(), "usage: net-merge get [flags] <url>")
		fs.PrintDefaults()
	}
	fs.Parse(args)
	if fs.NArg() != 1 {
		fs.Usage()
		os.Exit(2)
	}
	o.URL = fs.Arg(0)
	c.stats = 0
	logx.SetOutput(os.Stderr)
	if err := c.setup(); err != nil {
		die(err)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if localServer(ctx, o.URL) {
		l := engine.DirectLink()
		o.Links = func() []fetch.Link { return []fetch.Link{{Name: l.Name, Dial: l.DialContext}} }
	} else {
		_, bal, err := c.boot(nil)
		if err != nil {
			die(err)
		}
		o.Links = func() []fetch.Link {
			var out []fetch.Link
			for _, l := range bal.Links() {
				out = append(out, fetch.Link{Name: l.Name, Dial: l.DialContext})
			}
			return out
		}
	}

	start := time.Now()
	var prev, shown int64
	prevAt := start
	if !*quiet {
		o.Progress = func(p fetch.Progress) {
			now := time.Now()
			var got int64
			for _, n := range p.Links {
				got += n
			}
			rate := float64(got-prev) / now.Sub(prevAt).Seconds()
			prev, prevAt = got, now
			line := fmt.Sprintf("%s  %.1f Mbit/s", sizeOf(p.Done, p.Total), rate*8/1e6)
			fmt.Fprintf(os.Stderr, "\r%-*s", shown, line)
			shown = max(shown, int64(len(line)))
		}
	}
	res, err := fetch.Get(ctx, o)
	if shown > 0 {
		fmt.Fprintln(os.Stderr)
	}
	if err != nil {
		if ctx.Err() != nil {
			fmt.Fprintln(os.Stderr, "stopped; run the same command again to go on")
			os.Exit(130)
		}
		die(err)
	}
	if !*quiet {
		sec := max(time.Since(start).Seconds(), 0.001)
		var got int64
		var names []string
		for name, n := range res.Links {
			got += n
			names = append(names, name)
		}
		sort.Strings(names)
		for i, name := range names {
			names[i] = fmt.Sprintf("%s %.0f%%", name, 100*float64(res.Links[name])/float64(max(got, 1)))
		}
		fmt.Fprintf(os.Stderr, "%.1f MB in %.1f s, %.1f Mbit/s  (%s)\n", float64(res.Size)/1e6, sec, float64(got)*8/1e6/sec, strings.Join(names, ", "))
		if !res.Split && res.Size > 1<<20 {
			fmt.Fprintln(os.Stderr, "note: this server can't send a file in parts, so only one connection was used")
		}
	}
	fmt.Println(res.Path)
}

func sizeOf(done, total int64) string {
	if total <= 0 {
		return fmt.Sprintf("%.1f MB", float64(done)/1e6)
	}
	return fmt.Sprintf("%3.0f%%  %.1f of %.1f MB", 100*float64(done)/float64(total), float64(done)/1e6, float64(total)/1e6)
}

// localServer reports whether the address is on the LAN or a private network, which only the OS
// knows the way to.
func localServer(ctx context.Context, addr string) bool {
	u, err := url.Parse(addr)
	if err != nil {
		return false // fetch.Get explains it
	}
	ips, err := engine.Resolve(ctx, u.Hostname())
	return err == nil && len(ips) > 0 && (engine.IsLocal(ips[0]) || ips[0].IsLoopback())
}
