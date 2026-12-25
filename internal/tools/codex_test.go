package tools

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/abhirup-dev/tail-mode/internal/deliver"
	"github.com/abhirup-dev/tail-mode/internal/store"
)

// In T3, Codex is known by its MCP client name and gets one background wait for the whole thread; other
// agents get messages.
func TestCodexGetsThreadWait(t *testing.T) {
	t.Setenv("T3CODE_THREAD_ID", "th")
	_, notes := fakes(t)
	s := testStore(t)
	const recipe = ` wait --done --timeout 24h`
	for name, want := range map[string]bool{"codex-mcp-client": true, "other": false} {
		out, bad, err := callResult(connectAs(t, s, false, name), "tail_start", map[string]any{"cmd": "true", "dir": "/abs", "notify_end": true})
		if err != nil || bad || strings.Contains(out, recipe) != want || strings.Contains(out, "yield_time_ms") != want {
			t.Errorf("%s: %v %v\n%s", name, bad, err, out)
		}
	}
	if ns := notes(); len(ns) != 2 || !ns[0].FinalOnly || ns[0].Deliver != "t3:th" {
		t.Errorf("notifiers %+v", ns)
	}
}

// A subagent of Codex is not woken by its commands, so it must not take the thread's news.
func TestCodexSubagentGetsNoWait(t *testing.T) {
	t.Setenv("T3CODE_THREAD_ID", "th")
	fakes(t)
	cs := connectAs(t, testStore(t), false, "codex-mcp-client")
	for source, want := range map[string]bool{"user": true, "subagent": false} {
		res, err := cs.CallTool(context.Background(), &mcp.CallToolParams{Name: "tail_start", Arguments: map[string]any{"cmd": "true", "dir": "/abs", "notify_end": true},
			Meta: mcp.Meta{"x-codex-turn-metadata": map[string]any{"thread_source": source}}})
		if err != nil || res.IsError {
			t.Fatal(source, err, res)
		}
		if out := res.Content[0].(*mcp.TextContent).Text; strings.Contains(out, "wait --done") != want {
			t.Errorf("%s:\n%s", source, out)
		}
	}
}

// T3 passes on the last 1000 characters only, so the news must fit whole.
func TestThreadNewsFits(t *testing.T) {
	line := deliver.Line{ID: 9, Text: strings.Repeat("é long line ", 40)}
	var ds []deliver.Digest
	for i := range 8 {
		ds = append(ds, deliver.Digest{Job: fmt.Sprintf("j%06d", i), Name: strings.Repeat("n", 20), Status: "failed", Error: strings.Repeat("e", 300),
			Final: true, LastLine: &line, Lines: []deliver.Line{line, line, line}})
	}
	watched := make([]store.Job, 30)
	for i := range watched {
		watched[i] = store.Job{ID: fmt.Sprintf("j1%05d", i), Name: strings.Repeat("w", 60)}
	}
	for n := 1; n <= len(ds); n++ {
		out := ThreadNews(ds[:n], 0, watched)
		if len(out) > 1000 || strings.Count(out, "FINISHED · failed") != n || !strings.Contains(out, "Still watching 30") {
			t.Errorf("%d: %d bytes\n%s", n, len(out), out)
		}
		for _, d := range ds[:n] {
			if !strings.Contains(out, d.Job) {
				t.Errorf("%d: %s missing\n%s", n, d.Job, out)
			}
		}
	}
	if out := ThreadNews(ds, 3, watched); !strings.Contains(out, "3 more job(s) have news: run") {
		t.Error(out)
	}
	short := ThreadNews([]deliver.Digest{{Job: "j1", Name: "web", Status: "stopped", Final: true}}, 0, nil)
	if !strings.HasPrefix(short, "[tail-mode] web FINISHED") || !strings.Contains(short, "tail_read job=j1") {
		t.Error(short)
	}
}
