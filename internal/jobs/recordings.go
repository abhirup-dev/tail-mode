package jobs

import (
	"os"
	"path/filepath"
	"time"

	"github.com/abhirup-dev/tail-mode/internal/store"
)

// keepRecordings is how long an ended job's raw output is kept; its stored lines stay.
const keepRecordings = 7 * 24 * time.Hour

// sweepRecordings deletes old recordings. Each new worker calls it; errors only leave some for the next.
func sweepRecordings(s *store.Store) {
	root := filepath.Dir(s.RawPath("x"))
	es, _ := os.ReadDir(root)
	for _, e := range es {
		j, err := s.GetJob(e.Name(), "")
		if err == nil && !store.Live(j.Status) && j.EndedAt < time.Now().Add(-keepRecordings).UnixMilli() {
			_ = os.RemoveAll(filepath.Join(root, e.Name()))
		}
	}
}
