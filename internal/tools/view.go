package tools

import (
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"io/fs"
	"os"
	"strings"
	"time"

	"github.com/google/jsonschema-go/jsonschema"
	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/abhirup-dev/tail-mode/internal/jobs"
	"github.com/abhirup-dev/tail-mode/internal/source"
	"github.com/abhirup-dev/tail-mode/internal/store"
)

// tail_view is an MCP App (modelcontextprotocol.io/extensions/apps): the host (T3) reads viewURI when the
// tool is called and shows it in the thread. The page then calls tail_view_poll through the host, which
// routes it to this server, so the page needs no port or network access of its own.
const (
	viewURI   = "ui://tail-mode/view.html"
	viewMIME  = "text/html;profile=mcp-app"
	viewPoll  = time.Second      // how long a poll waits for output
	viewMax   = 128 << 10        // bytes per poll
	viewStart = 10 * time.Second // how long a new job may take to start recording
)

// viewHTML is built from ui/ (npm run build): xterm.js and the MCP Apps SDK in one file.
//
//go:embed view.html
var viewHTML string

type ViewIn struct {
	Job string `json:"job,omitempty" jsonschema:"show this job (id, or the name of one of yours) instead of starting one"`
	StartIn
}

type PollIn struct {
	Job    string `json:"job" jsonschema:"job id"`
	Offset int64  `json:"offset,omitempty" jsonschema:"next from the previous poll"`
	Stored bool   `json:"stored,omitempty" jsonschema:"the previous poll had raw false"`
}

// PollOut is one poll. Next is a byte offset into the recording, or a line cursor for a job without one.
type PollOut struct {
	Data   []byte `json:"data"` // base64 in JSON
	Next   int64  `json:"next"`
	Reset  bool   `json:"reset,omitempty"` // clear the screen first: the recording broke off, Data is stored lines
	Done   bool   `json:"done"`            // ended, and everything was sent
	Live   bool   `json:"live"`
	Status string `json:"status"`
	Cmd    string `json:"cmd"`
	On     string `json:"on"`
	Raw    bool   `json:"raw"`
	Start  int64  `json:"started_at"`
	End    int64  `json:"ended_at,omitempty"`
	Cols   int    `json:"cols"`
	Rows   int    `json:"rows"`
}

func (h *handler) addView(srv *mcp.Server) {
	srv.AddResource(&mcp.Resource{URI: viewURI, Name: "tail-view", MIMEType: viewMIME},
		func(context.Context, *mcp.ReadResourceRequest) (*mcp.ReadResourceResult, error) {
			return &mcp.ReadResourceResult{Contents: []*mcp.ResourceContents{{URI: viewURI, MIMEType: viewMIME, Text: viewHTML,
				Meta: mcp.Meta{"ui": map[string]any{"prefersBorder": false}}}}}, nil
		})

	view := tool("tail_view", "Show the user a job's live terminal inside the thread. Use it when the user wants to see or watch a job. "+
		"job attaches to one that is already running (or has ended), at any time: it shows the output so far, then goes on live. "+
		"Or pass tail_start's params to start a job and show it in one call. The job is not affected, and you get no output "+
		"from it: tail_read and tail_wait work as usual.",
		func(ctx context.Context, in ViewIn) (string, error) {
			if in.Job == "" {
				in.View = true
				if in.NotifyEnd == nil {
					yes := true
					in.NotifyEnd = &yes
				}
				return h.start(ctx, in.StartIn)
			}
			if in.Cmd != "" || in.File != "" || in.Source != "" {
				return "", fail("drop job to start a new one", "job shows an existing job; it does not mix with cmd, file or source")
			}
			j, err := h.job(in.Job, h.owner(in.Caller))
			if err != nil {
				return "", err
			}
			result(ctx).Job = j.ID
			return kv(f("showing", j.Label()+" "+j.StatusText())), nil
		})
	srv.AddTool(&mcp.Tool{Name: view.Name, Description: view.Description, InputSchema: view.InputSchema,
		Meta: mcp.Meta{"ui": map[string]any{"resourceUri": viewURI}}},
		func(ctx context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			res, r := &mcp.CallToolResult{}, &Result{}
			text, err := view.call(context.WithValue(ctx, resultKey{}, r), req.Params.Arguments)
			if err != nil {
				res.SetError(err)
				return res, nil
			}
			// The page finds the job in _meta, or in this last line where a host drops _meta. Not in
			// structuredContent: some clients then show the model only that.
			res.Meta = mcp.Meta{"job": r.Job}
			res.Content = []mcp.Content{&mcp.TextContent{Text: text}, &mcp.TextContent{Text: "view of job " + r.Job}}
			return res, nil
		})

	schema, err := jsonschema.For[PollIn](nil)
	if err != nil {
		panic(err)
	}
	// ReadOnlyHint is what lets the page poll: T3 asks the user before every other call an app makes.
	srv.AddTool(&mcp.Tool{Name: "tail_view_poll", Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true}, Description: "Internal: tail_view's page reads output with it.", InputSchema: schema,
		Meta: mcp.Meta{"ui": map[string]any{"visibility": []string{"app"}}}},
		func(ctx context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			res := &mcp.CallToolResult{}
			var in PollIn
			err := json.Unmarshal(req.Params.Arguments, &in)
			var out PollOut
			if err == nil {
				out, err = h.poll(ctx, in)
			}
			if err != nil {
				res.SetError(err)
				return res, nil
			}
			b, err := json.Marshal(out)
			res.Content = []mcp.Content{&mcp.TextContent{Text: string(b)}}
			return res, err
		})
}

// poll returns output from in.Offset on, waiting up to viewPoll for some.
func (h *handler) poll(ctx context.Context, in PollIn) (PollOut, error) {
	for deadline := time.Now().Add(viewPoll); ; {
		j, err := h.s.GetJob(in.Job, "")
		if errors.Is(err, store.ErrNotFound) { // for good: the page must stop asking
			now := store.NowMS()
			return PollOut{Done: true, Status: "job not found", Start: now, End: now, Cols: source.ViewCols, Rows: source.ViewRows}, nil
		}
		if err != nil {
			return PollOut{}, err
		}
		if j, err = jobs.Refresh(h.s, j); err != nil { // before reading: an ended job writes no more
			return PollOut{}, err
		}
		out := PollOut{Live: store.Live(j.Status), Status: j.StatusText(), Cmd: j.Describe, On: "local", Next: in.Offset,
			Start: j.StartedAt, End: j.EndedAt, Cols: source.ViewCols, Rows: source.ViewRows}
		if j.Target != "" {
			out.On = j.Target
		}
		if out.Raw = !in.Stored; out.Raw {
			if out.Raw, err = h.recorded(j, out.Live); err != nil {
				return PollOut{}, err
			}
			if out.Raw {
				out.Data, out.Next, err = source.ReadRecording(h.s.RawPath(j.ID), in.Offset, viewMax)
				if errors.Is(err, fs.ErrNotExist) { // its worker has not started yet
					err = nil
				}
			} else { // offsets were bytes and are line ids from here on: start over
				out.Next, out.Reset = 0, in.Offset > 0
			}
		}
		if !out.Raw {
			err = readStored(h.s, j.ID, &out)
		}
		if err != nil {
			return PollOut{}, err
		}
		moved := out.Reset || out.Next != in.Offset // maybe without data: it was all trimmed
		out.Done = !out.Live && !moved
		if moved || out.Done || time.Now().After(deadline) {
			return out, nil
		}
		select {
		case <-ctx.Done():
			return out, ctx.Err()
		case <-time.After(80 * time.Millisecond):
		}
	}
}

// recorded reports whether j's recording has all its output; if not (an old job, a full disk, a worker of
// an older version in between), a view shows the stored lines.
func (h *handler) recorded(j store.Job, live bool) (bool, error) {
	dir := h.s.RawPath(j.ID)
	off, err := h.s.Offset(j.ID)
	if err != nil || !source.Complete(dir, off) {
		return false, err
	}
	if source.Recorded(dir) > 0 {
		return true, nil
	}
	_, err = os.Stat(dir)
	return live && (err == nil || time.Since(time.UnixMilli(j.StartedAt)) < viewStart), nil
}

// readStored is the fallback for a job without a recording: its stored lines, as plain text.
func readStored(s *store.Store, id string, out *PollOut) error {
	q := store.ReadQuery{Job: id, After: out.Next, Limit: 1000}
	if out.Next == 0 {
		q.Tail = 1000
	}
	lines, err := s.Read(q)
	if err != nil || len(lines) == 0 {
		return err
	}
	var b strings.Builder
	for _, l := range lines {
		if b.WriteString(l.Text + "\r\n"); b.Len() >= viewMax {
			out.Next = l.ID
			break
		}
		out.Next = l.ID
	}
	out.Data = []byte(b.String())
	return nil
}
