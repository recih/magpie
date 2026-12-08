package gateway

import (
	"strings"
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
			lead.mu.Lock()
			lead.sessionID, lead.sessions = "lead", []string{t.TempDir()}
			lead.timer = time.AfterFunc(runTimeout, func() { lead.abort() })
			lead.ends = time.Now().Add(runTimeout)
			lead.mu.Unlock()
			var guards string
			h.first = func(run *subscriptionRun, req *Request) {
				if guards != "null" && string(req.Safeguards) != guards {
					t.Error("recovery lost the request's safeguards")
				}
				if req.branch != nil || len(req.Messages) != 3 {
					t.Fatal("recovery reused the incomplete native turn or lost client history")
				}
				last := req.Messages[len(req.Messages)-1].Parts
				if len(last) != 1 || last[0].Kind != ToolResult || last[0].CallID != "edit" || last[0].Text != "done" {
					t.Error("recovery must keep just the completed result")
				}
				h.says(run, "recovered")
			}
			// The old code delivered the partial result here. Finish that
			// segment so the regression fails without waiting for a timeout.
			go func() {
				result, ok := <-waiters[0]
				if !ok {
					return
				}
				if result.Content[0]["text"] != "lead result" {
					h.says(lead, "wrong run")
					return
				}
				if tc.all && resultOf(t, waiters[1]) != "second" {
					t.Error("the lead lost its second result")
				}
				h.says(lead, "continued")
			}()
			var deadline time.Time
			for attempt := 0; attempt < 2; attempt++ {
				guards = "null"
				if attempt == 1 {
					guards = strings.ReplaceAll(guardsAt(0, ""), "toolu_01Capture000", "edit")
				}
				got := h.askWithSafeguards(guards, user, remapCalls("edit={}"), remapResults("edit=done"))
				if len(got) != 1 || got[0] != "text recovered" || h.runs() != 2+attempt {
					t.Fatalf("partial reply resumed the original run: %v", got)
				}
				lead.mu.Lock()
				waiting := !lead.resuming && lead.segment == nil && lead.pending["edit"] != nil
				ends := lead.ends
				lead.mu.Unlock()
				if !waiting || time.Until(ends) > parkLongest || attempt > 0 && ends.After(deadline) {
					t.Fatal("the partial request consumed the lead or extended its wait")
				}
				deadline = ends
			}
			h.first = nil
			got := h.ask(user, remapCalls("edit={}", "bash={}"), remapResults("edit=lead result", "bash=second"))
			if len(got) != 1 || got[0] != "text continued" || h.runs() != 3 {
				t.Fatalf("complete lead reply: %v", got)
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
			if resultOf(t, waiters[0]) != "first" {
				t.Error("wrong first result")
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

// Once another request has claimed the run, a retry looks for a branch
// on disk. Cutting after the first call would also include the second.
func TestClaudePartialToolReplyBranch(t *testing.T) {
	b := newSubscriptionBridge()
	user := Message{Role: "user", Parts: []Part{{Kind: Text, Text: "two calls"}}}
	run := &subscriptionRun{sessionID: "lead", sessions: []string{t.TempDir()}, tui: true, resuming: true, told: historyKey([]Message{user})}
	b.runs["lead"] = run
	run.noteLines("both", "", "m", []string{"edit", "bash"})
	run.park()
	req := &Request{Messages: []Message{user,
		{Role: "assistant", Parts: []Part{{Kind: ToolCall, ID: "edit"}}},
		{Role: "user", Parts: []Part{{Kind: ToolResult, CallID: "edit", Text: "done"}}},
	}}
	if branch, _ := b.branch(req, ""); branch != nil {
		t.Fatal("the branch would restore a call the client never saw")
	}
	req.Messages[1].Parts = append(req.Messages[1].Parts, Part{Kind: ToolCall, ID: "bash"})
	req.Messages[2].Parts = append(req.Messages[2].Parts, Part{Kind: ToolResult, CallID: "bash", Text: "second"})
	if branch, why := b.branch(req, ""); branch == nil || branch.cut != "both" {
		t.Fatalf("complete fork lost its session: %s", why)
	}
}
