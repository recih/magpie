package gateway

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/yetone/magpie/internal/provider"
)

func TestRemoteMessagesGatherNativeBlocks(t *testing.T) {
	const message = `{"id":"msg_a","type":"message","role":"assistant","model":"m","content":[{"type":"thinking","thinking":"why","signature":"sealed"},{"type":"text","text":"here","citations":[{"type":"web_search_result_location","url":"https://example.test"}]},{"type":"redacted_thinking","data":"opaque"},{"type":"server_tool_use","id":"srvtoolu_a","name":"web_search","input":{"query":"a"}},{"type":"web_search_tool_result","tool_use_id":"srvtoolu_a","content":[]},{"type":"tool_use","id":"toolu_a","name":"read","input":{"path":"a"}}],"stop_reason":"tool_use","stop_sequence":null,"stop_details":null,"safeguard_results":[],"usage":{"cache_read_input_tokens":41,"input_tokens":5,"output_tokens":12}}`
	var stream strings.Builder
	for _, e := range anthropicWholeEvents([]byte(message)) {
		b, err := json.Marshal(e.data)
		if err != nil {
			t.Fatal(err)
		}
		fmt.Fprintf(&stream, "event: %s\ndata: %s\n\n", e.name, b)
	}
	got, status, err := gatherMessages(strings.NewReader(stream.String()))
	var want, actual any
	if err != nil || status != 200 || json.Unmarshal(got, &actual) != nil || json.Unmarshal([]byte(message), &want) != nil {
		t.Fatalf("%d %s: %v", status, got, err)
	}
	if !reflect.DeepEqual(want, actual) {
		t.Fatalf("gathered %s", got)
	}
}

func TestRemoteMessagesGatherCut(t *testing.T) {
	const start = "data: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_a\"}}\n\n"
	const tool = "data: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"tool_use\",\"id\":\"toolu_a\",\"input\":{}}}\n\n"
	for _, tail := range []string{"", "data: {\"type\":\"message_stop\"}\n\n", "data: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"input_json_delta\",\"partial_json\":\"{\"}}\n\ndata: {\"type\":\"content_block_stop\",\"index\":0}\n\n"} {
		if msg, code, err := gatherMessages(strings.NewReader(start + tool + tail)); code != 502 || err == nil || msg != nil {
			t.Fatalf("cut yielded %d %s: %v", code, msg, err)
		}
	}
	failure := `{"type":"error","error":{"status":429,"type":"rate_limit_error","message":"busy"}}`
	if msg, status, err := gatherMessages(strings.NewReader(start + tool + "data: " + failure + "\n\n")); status != 429 || err != nil || string(msg) != failure {
		t.Fatalf("%d %s %v", status, msg, err)
	}
}

// The upstream waits for the proxy to actually read a heartbeat from the
// remote gateway before sending any content. The local client gets one JSON
// message even though the proxy would time out waiting for that message.
func TestRemoteMessagesWholeAcrossQuietProxy(t *testing.T) {
	fresh(t)
	quietFast(t)
	heard := make(chan struct{})
	var once sync.Once
	const message = `{"id":"msg_quiet","type":"message","role":"assistant","model":"m1","content":[{"type":"text","text":"hello"}],"stop_reason":"end_turn","usage":{"input_tokens":5,"output_tokens":2}}`
	vendor := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		if !streamOf(body) {
			http.Error(w, "expected SSE request", 400)
			return
		}
		select {
		case <-heard:
		case <-r.Context().Done():
			return
		case <-time.After(5 * time.Second):
			http.Error(w, "no heartbeat reached proxy", 524)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		for _, e := range anthropicWholeEvents([]byte(message)) {
			b, _ := json.Marshal(e.data)
			fmt.Fprintf(w, "event: %s\ndata: %s\n\n", e.name, b)
		}
	}))
	t.Cleanup(vendor.Close)
	if err := provider.Save(provider.Provider{ID: "fixture", Key: "k", Models: []string{"m1"}, Anthropic: vendor.URL}); err != nil {
		t.Fatal(err)
	}
	remote := httptest.NewServer(New().Handler())
	t.Cleanup(remote.Close)
	addr, _ := url.Parse(remote.URL)
	proxy := httputil.NewSingleHostReverseProxy(addr)
	proxy.ModifyResponse = func(res *http.Response) error {
		if !strings.HasPrefix(res.Header.Get("Content-Type"), "text/event-stream") {
			return nil
		}
		br := bufio.NewReader(res.Body)
		line, err := br.ReadString('\n')
		if err != nil {
			return err
		}
		if strings.HasPrefix(line, ":") {
			once.Do(func() { close(heard) })
		}
		res.Body = struct {
			io.Reader
			io.Closer
		}{io.MultiReader(strings.NewReader(line), br), res.Body}
		return nil
	}
	edge := httptest.NewServer(proxy)
	t.Cleanup(edge.Close)
	if err := provider.Save(provider.Provider{ID: "office", Preset: provider.RemoteMagpiePreset, Chat: edge.URL, Key: "remote-key"}); err != nil {
		t.Fatal(err)
	}
	office, _ := provider.Find("office")
	if _, err := office.Fetch(context.Background()); err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest("POST", "/v1/messages", strings.NewReader(`{"model":"office/fixture/m1","stream":false,"max_tokens":20,"messages":[{"role":"user","content":"hi"}]}`))
	req.RemoteAddr = "127.0.0.1:51000"
	req.Header.Set("User-Agent", "claude-cli/2.1.333")
	rec := httptest.NewRecorder()
	New().Handler().ServeHTTP(rec, req)
	if rec.Code != 200 || !strings.HasPrefix(rec.Header().Get("Content-Type"), "application/json") || !json.Valid(rec.Body.Bytes()) || !strings.Contains(rec.Body.String(), "hello") {
		t.Fatalf("non-streaming client received %d %s %s", rec.Code, rec.Header(), rec.Body)
	}
}
