package source

import (
	"bytes"
	"regexp"
	"time"

	"github.com/charmbracelet/x/ansi"
)

const (
	redrawEvery = 10 * time.Second // while a display redraws itself, how often its changed rows are stored
	redrawQuiet = 2 * time.Second  // no redraw for this long: the display has settled
	redrawRows  = 200              // rows remembered above the cursor
)

// moves matches the sequences that leave the current row: cursor up/down, next/previous line, erase
// below, reverse index.
var moves = regexp.MustCompile(`\x1b(?:\[[0-9;]*[ABEFJ]|M)`)

// redraws turns a terminal's raw lines into lines worth storing. Output that only scrolls passes straight
// through clean. Once the command moves the cursor up to draw over its own rows (multi-line progress), rows
// are held, and only those that changed are returned: every redrawEvery, and when the redrawing stops.
//
// It knows rows, not columns: writing after "\r" or a move replaces the whole row. Whenever line, tick or
// end returns lines, nothing is held any more.
type redraws struct {
	rows     []row
	cur      int // the cursor's row; len(rows) = a new one
	active   bool
	last     time.Time // last move up
	returned time.Time // last time held rows were returned
	parser   *ansi.Parser
}

type row struct {
	text []byte
	sent string
}

func (s *redraws) line(raw []byte, now time.Time) []string {
	raw = bytes.TrimPrefix(raw, []byte(eofEcho))
	if s.cur == len(s.rows) && !moves.Match(raw) {
		l, ok := clean(raw)
		s.cur++
		if !ok { // nothing to store, but the cursor moved
			s.rows = append(s.rows, row{})
			return s.trim(s.tick(now), now)
		}
		if s.active {
			s.rows = append(s.rows, row{text: []byte(l)})
			return s.trim(s.due(now), now)
		}
		s.rows = append(s.rows, row{text: []byte(l), sent: l})
		return s.trim([]string{l}, now)
	}
	s.draw(raw, now)
	return s.trim(s.due(now), now)
}

// draw applies raw and the newline after it to the rows.
func (s *redraws) draw(raw []byte, now time.Time) {
	if s.parser == nil {
		s.parser = ansi.NewParser()
	}
	p := s.parser
	fresh := true // the next text replaces the row
	for state := byte(0); len(raw) > 0; {
		seq, _, n, next := ansi.DecodeSequence(raw, state, p)
		if n == 0 {
			break
		}
		raw, state = raw[n:], next
		c := seq[0]
		switch {
		case c == '\r':
			fresh = true
		case c == '\t' || c >= 0x20 && c != 0x7f && (c < 0x80 || c > 0x9f):
			r := s.at(s.cur)
			if fresh {
				r.text, fresh = r.text[:0], false
			}
			if len(r.text) < maxLine {
				r.text = append(r.text, seq...)
			}
		case len(seq) == 2 && seq[1] == 'M':
			s.up(1, now)
			fresh = true
		case len(seq) > 2 && seq[1] == '[':
			arg, _ := p.Param(0, 0)
			switch seq[len(seq)-1] {
			case 'A', 'F':
				s.up(max(arg, 1), now)
				fresh = true
			case 'B', 'E':
				s.cur = min(s.cur+max(arg, 1), len(s.rows))
				fresh = true
			case 'G':
				fresh = fresh || arg <= 1
			case 'K':
				if arg == 2 || arg == 0 && fresh {
					s.erase(s.cur, s.cur+1)
				}
			case 'J':
				if arg == 0 {
					from := s.cur
					if !fresh {
						from++
					}
					s.erase(from, len(s.rows))
				}
			}
		}
	}
	s.at(s.cur)
	s.cur++
}

func (s *redraws) at(i int) *row {
	for len(s.rows) <= i {
		s.rows = append(s.rows, row{})
	}
	return &s.rows[i]
}

func (s *redraws) erase(from, to int) {
	for i := from; i < min(to, len(s.rows)); i++ {
		s.rows[i].text = s.rows[i].text[:0]
	}
}

func (s *redraws) up(n int, now time.Time) {
	if !s.active {
		s.active, s.returned = true, now
	}
	s.cur, s.last = max(s.cur-n, 0), now
}

// tick returns the held rows that are due without a new line.
func (s *redraws) tick(now time.Time) []string {
	if !s.active {
		return nil
	}
	return s.due(now)
}

func (s *redraws) due(now time.Time) []string {
	if s.active && now.Sub(s.last) >= redrawQuiet {
		s.active = false
	}
	if s.active && now.Sub(s.returned) < redrawEvery {
		return nil
	}
	return s.end(now)
}

// end returns every changed row. A row that only moved (a log line was printed above the display) is not
// a change.
func (s *redraws) end(now time.Time) (out []string) {
	s.returned = now
	gone := map[string]int{}
	for _, r := range s.rows {
		if r.sent != "" && r.sent != string(r.text) {
			gone[r.sent]++
		}
	}
	for i := range s.rows {
		r := &s.rows[i]
		text := string(r.text)
		if text == r.sent || text == "" { // an erased row may be about to be drawn again: keep sent
			continue
		}
		if gone[text] > 0 {
			gone[text]--
		} else {
			out = append(out, text)
		}
		r.sent = text
	}
	return out
}

// trim forgets old rows, returning them first if they are held.
func (s *redraws) trim(out []string, now time.Time) []string {
	if len(s.rows) < 2*redrawRows {
		return out
	}
	out = append(out, s.end(now)...)
	cut := len(s.rows) - redrawRows
	s.rows = append([]row(nil), s.rows[cut:]...)
	s.cur = max(s.cur-cut, 0)
	return out
}

// held reports whether a changed row has not been returned yet.
func (s *redraws) held() bool {
	if !s.active {
		return false
	}
	for _, r := range s.rows {
		if len(r.text) > 0 && string(r.text) != r.sent {
			return true
		}
	}
	return false
}
