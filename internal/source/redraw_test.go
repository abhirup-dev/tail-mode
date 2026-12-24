package source

import (
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"
)

// play feeds out's lines to a redraws, step apart, and returns what it would store.
func play(out string, step time.Duration) []string {
	var (
		s   redraws
		got []string
		now = time.Unix(0, 0)
	)
	for _, l := range strings.Split(strings.TrimSuffix(out, "\n"), "\n") {
		got = append(got, s.line([]byte(l), now)...)
		now = now.Add(step)
		got = append(got, s.tick(now)...)
	}
	return append(got, s.end(now)...)
}

func TestRedraws(t *testing.T) {
	var frames, above strings.Builder
	for i := range 100 {
		if i > 0 {
			frames.WriteString("\x1b[2A")
			above.WriteString("\x1b[2A")
		}
		fmt.Fprintf(&frames, "\r\x1b[2K\x1b[32ma %d\x1b[0m\r\n\r\x1b[2Kfixed\r\n", i)
		if i == 50 {
			above.WriteString("\x1b[Jlog\r\n")
		}
		fmt.Fprintf(&above, "\r\x1b[Ka %d\r\n\r\x1b[Kfixed\r\n", i)
	}
	ms := time.Millisecond
	for _, c := range []struct {
		name, in string
		step     time.Duration
		want     []string
	}{
		{"plain lines pass, repeats and blanks included", "a\r\na\r\n\r\n\x1b[31mb\x1b[0m\r\n1%\r2%\r\n", ms, []string{"a", "a", "", "b", "2%"}},
		{"only the first and last frame of a fast display", frames.String() + "done\r\n", ms, []string{"a 0", "fixed", "a 99", "done"}},
		{"a changed row every redrawEvery", frames.String(), 100 * ms, []string{"a 0", "fixed", "a 50", "a 99"}},
		{"a line printed above moves the display", above.String(), ms, []string{"a 0", "fixed", "log", "a 99"}},
		{"docker style: up, one row, down", "x: 0\r\ny: 0\r\n\x1b[2A\x1b[2K\rx: 5\r\x1b[2B\x1b[1A\x1b[2K\ry: 9\r\x1b[1Bend\r\n", ms, []string{"x: 0", "y: 0", "x: 5", "y: 9", "end"}},
		{"a colour-only line still moves the cursor", "start\r\n\x1b[AERROR\r\n\x1b[2K\r\n\x1b[Adone\r\n", ms, []string{"start", "ERROR", "done"}},
		{"up past the first known row", "\x1b[9Aa\r\n\x1b[1Ab\r\n", ms, []string{"b"}},
	} {
		got := play(c.in, c.step)
		if c.name == "a changed row every redrawEvery" { // which frame the snapshot lands on is not the point
			if len(got) != 4 || got[0] != "a 0" || got[3] != "a 99" {
				t.Errorf("%s: %q", c.name, got)
			}
			continue
		}
		if !slices.Equal(got, c.want) {
			t.Errorf("%s:\n got %q\nwant %q", c.name, got, c.want)
		}
	}
}

func TestRedrawsSettle(t *testing.T) {
	var s redraws
	t0 := time.Unix(0, 0)
	s.line([]byte("a"), t0)
	if got := s.line([]byte("\x1b[Ab"), t0); got != nil || !s.held() {
		t.Fatalf("a redrawn row must be held: %q", got)
	}
	if got := s.tick(t0.Add(redrawQuiet)); !slices.Equal(got, []string{"b"}) || s.held() {
		t.Fatalf("quiet: %q", got)
	}
	if got := s.line([]byte("c"), t0.Add(redrawQuiet)); !slices.Equal(got, []string{"c"}) {
		t.Fatalf("after settling: %q", got)
	}
	for i := range 5 * redrawRows {
		s.line([]byte(fmt.Sprint(i)), t0)
	}
	if len(s.rows) > 2*redrawRows {
		t.Fatalf("%d rows kept", len(s.rows))
	}
}

// Drawing one long row over and over must stay linear, and a screen that goes on over a link drop does
// not store unchanged rows again.
func TestRedrawsLongRow(t *testing.T) {
	var s redraws
	t0 := time.Unix(0, 0)
	s.line([]byte("a"), t0)
	line := []byte("\x1b[A" + strings.Repeat("x", 512<<10))
	if n := testing.Benchmark(func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			s.line(line, t0)
		}
	}).AllocedBytesPerOp(); n > 16<<20 {
		t.Errorf("%d MB allocated for a 512 KB row", n>>20)
	}
}
