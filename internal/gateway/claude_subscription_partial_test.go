package gateway

import (
	"testing"
	"time"
)

// The bridge finished the reply, but the stream to the client broke after
// the first call. Its result must not commit the run to waiting for a
// second result this conversation can never supply.
func TestClaudePartialToolReply(t *testing.T) {
	for _, tc := range []struct {
		name string
		all  bool
	}{
		{"both waiting", true},
		{"second callback late", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newRemapHarness(t)
			var waiters []chan mcpToolResult
			h.first = func(run *subscriptionRun, _ *Request) {
				waiters = h.calls(run, tc.all, shownCall{"edit", "read", "{}"}, shownCall{"bash", "read", "{}"})
			}
			user := remapUser("two calls")
			if reply := h.ask(user); len(reply) != 2 {
				t.Fatalf("first reply: %v", reply)
			}
			lead := h.started[0]
			lead.noteLines("both", "", "m", []string{"edit", "bash"})
			lead.sessionID, lead.sessions = "lead", []string{t.TempDir()}
			h.first = func(run *subscriptionRun, req *Request) {
				if req.branch != nil || len(req.Messages) != 3 {
					t.Error("recovery reused the incomplete native turn or lost client history")
				}
				last := req.Messages[len(req.Messages)-1].Parts
				if len(last) != 1 || last[0].Kind != ToolResult || last[0].CallID != "edit" || last[0].Text != "done" {
					t.Error("recovery must keep just the completed result")
				}
				h.says(run, "recovered")
			}
			// Let the old code return a reply instead of hanging the test.
			stop := make(chan struct{})
			defer close(stop)
			go func() {
				select {
				case <-stop:
				case _, ok := <-waiters[0]:
					if ok {
						h.says(lead, "wrong run")
					}
				}
			}()
			got := h.ask(user, remapCalls("edit={}"), remapResults("edit=done"))
			if len(got) != 1 || got[0] != "text recovered" || h.runs() != 2 {
				t.Fatalf("partial reply resumed the original run: %v", got)
			}
			lead.mu.Lock()
			defer lead.mu.Unlock()
			if lead.resuming || lead.segment != nil || lead.pending["edit"] == nil || lead.early["bash"].Content != nil {
				t.Error("the original run must remain available for a complete fork")
			}
		})
	}
}

func TestClaudeVisibleToolCalls(t *testing.T) {
	for _, both := range []bool{false, true} {
		h := newRemapHarness(t)
		var waiters []chan mcpToolResult
		h.first = func(run *subscriptionRun, _ *Request) {
			waiters = h.calls(run, true, shownCall{"a", "read", "{}"}, shownCall{"b", "read", "{}"})
		}
		user := remapUser("two calls")
		h.ask(user)
		run := h.started[0]
		h.first = nil
		results := []string{"a=first"}
		if both {
			results = append(results, "b=second")
		}
		go func() {
			select {
			case r, ok := <-waiters[0]:
				if !ok {
					return
				}
				if r.Content[0]["text"] != "first" {
					t.Error("wrong first result")
				}
			case <-time.After(3 * time.Second):
				t.Error("first result not delivered")
			}
			if both && resultOf(t, waiters[1]) != "second" {
				t.Error("wrong second result")
			}
			h.says(run, "continued")
		}()
		got := h.ask(user, remapCalls("a={}", "b={}"), remapResults(results...))
		if len(got) != 1 || got[0] != "text continued" || h.runs() != 1 {
			t.Fatalf("both=%v: %v", both, got)
		}
		run.mu.Lock()
		waiting := run.pending["b"] != nil
		run.mu.Unlock()
		if waiting == both {
			t.Fatalf("both=%v: second waiting=%v", both, waiting)
		}
	}
}
