package main

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

const testToken = "0123456789abcdef0123456789abcdef"

// writeFakeCLI writes a shell script standing in for kiro-cli and returns its path.
func writeFakeCLI(t *testing.T, body string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "kiro-cli")
	if err := os.WriteFile(p, []byte("#!/bin/sh\n"+body), 0o755); err != nil {
		t.Fatal(err)
	}
	return p
}

func newTestServer(t *testing.T, cli string) (*Server, *httptest.Server) {
	t.Helper()
	if cli == "" {
		cli = writeFakeCLI(t, `printf 'fake-kiro'; for a in "$@"; do printf ' [%s]' "$a"; done; printf '\n'`)
	}
	cfg := Config{
		Port:           "0",
		StateDir:       t.TempDir(),
		Token:          testToken,
		APIKey:         "test-key",
		KiroCLI:        cli,
		MaxConcurrent:  2,
		JobTimeout:     30 * time.Second,
		MaxOutputBytes: 1 << 20,
		JobTTL:         time.Hour,
		JobMaxTotal:    32 << 20,
		GCInterval:     time.Hour,
		PublicURL:      "https://example.test",
	}
	s, err := newServer(cfg)
	if err != nil {
		t.Fatal(err)
	}
	ts := httptest.NewServer(s.newMux())
	t.Cleanup(func() {
		ts.Close()
		s.mgr.GC()
	})
	return s, ts
}

func postRPC(t *testing.T, url, token string, payload any) (*http.Response, []byte) {
	t.Helper()
	b, _ := json.Marshal(payload)
	req, _ := http.NewRequest(http.MethodPost, url+"/", bytes.NewReader(b))
	req.Header.Set("Content-Type", "application/json")
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	out, _ := io.ReadAll(resp.Body)
	return resp, out
}

func callTool(t *testing.T, url string, id int, name string, args map[string]any) (map[string]any, bool) {
	t.Helper()
	resp, body := postRPC(t, url, testToken, map[string]any{
		"jsonrpc": "2.0", "id": id, "method": "tools/call",
		"params": map[string]any{"name": name, "arguments": args},
	})
	if resp.StatusCode != 200 {
		t.Fatalf("tools/call %s: http %d: %s", name, resp.StatusCode, body)
	}
	var out struct {
		Result map[string]any `json:"result"`
		Error  map[string]any `json:"error"`
	}
	if err := json.Unmarshal(body, &out); err != nil {
		t.Fatalf("decode: %v: %s", err, body)
	}
	if out.Error != nil {
		t.Fatalf("tools/call %s rpc error: %v", name, out.Error)
	}
	isErr, _ := out.Result["isError"].(bool)
	content, _ := out.Result["content"].([]any)
	if len(content) == 0 {
		t.Fatalf("tools/call %s: empty content: %s", name, body)
	}
	text, _ := content[0].(map[string]any)["text"].(string)
	doc := map[string]any{}
	if err := json.Unmarshal([]byte(text), &doc); err != nil {
		t.Fatalf("tools/call %s: result text not JSON: %v: %q", name, err, text)
	}
	return doc, isErr
}

func waitTerminal(t *testing.T, url, jobID string, timeout time.Duration) map[string]any {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		doc, isErr := callTool(t, url, 99, "kiro_status", map[string]any{"job_id": jobID})
		if isErr {
			t.Fatalf("kiro_status error: %v", doc)
		}
		if st, _ := doc["status"].(string); st == statusDone || st == statusFailed || st == statusCanceled {
			return doc
		}
		if time.Now().After(deadline) {
			t.Fatalf("job %s did not finish: %v", jobID, doc)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func TestAuthRequired(t *testing.T) {
	s, ts := newTestServer(t, "")
	defer ts.Close()

	for _, tok := range []string{"", "wrong-token"} {
		resp, _ := postRPC(t, ts.URL, tok, map[string]any{"jsonrpc": "2.0", "id": 1, "method": "tools/list"})
		if resp.StatusCode != http.StatusUnauthorized {
			t.Fatalf("token %q: got %d want 401", tok, resp.StatusCode)
		}
		if !strings.HasPrefix(resp.Header.Get("WWW-Authenticate"), "Bearer") {
			t.Fatalf("missing WWW-Authenticate: %q", resp.Header.Get("WWW-Authenticate"))
		}
	}

	req, _ := http.NewRequest(http.MethodGet, ts.URL+"/healthz", nil)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("healthz without token: %d want 401", resp.StatusCode)
	}

	req, _ = http.NewRequest(http.MethodGet, ts.URL+"/healthz", nil)
	req.Header.Set("Authorization", "Bearer "+testToken)
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		t.Fatalf("healthz with token: %d", resp.StatusCode)
	}
	var h healthDoc
	if err := json.NewDecoder(resp.Body).Decode(&h); err != nil {
		t.Fatal(err)
	}
	if h.Service != "kiro-mcp" || h.Status != "ok" || h.Auth != "bearer" || !h.KiroCLIFound || !h.APIKeyPresent {
		t.Fatalf("health: %+v", h)
	}
	// The token must never leak into the health document.
	raw, _ := json.Marshal(h)
	if strings.Contains(string(raw), testToken) {
		t.Fatal("health leaks the token")
	}
	_ = s
}

func TestInitializeAndToolsList(t *testing.T) {
	_, ts := newTestServer(t, "")
	defer ts.Close()

	resp, body := postRPC(t, ts.URL, testToken, map[string]any{
		"jsonrpc": "2.0", "id": 1, "method": "initialize",
		"params": map[string]any{"protocolVersion": "2025-06-18"},
	})
	if resp.StatusCode != 200 {
		t.Fatalf("initialize: %d %s", resp.StatusCode, body)
	}
	var initOut struct {
		Result struct {
			ProtocolVersion string         `json:"protocolVersion"`
			ServerInfo      map[string]any `json:"serverInfo"`
		} `json:"result"`
	}
	if err := json.Unmarshal(body, &initOut); err != nil {
		t.Fatal(err)
	}
	if initOut.Result.ProtocolVersion != "2025-06-18" || initOut.Result.ServerInfo["name"] != "kiro-mcp" {
		t.Fatalf("initialize: %s", body)
	}

	_, body = postRPC(t, ts.URL, testToken, map[string]any{"jsonrpc": "2.0", "id": 2, "method": "tools/list"})
	var list struct {
		Result struct {
			Tools []struct {
				Name string `json:"name"`
			} `json:"tools"`
		} `json:"result"`
	}
	if err := json.Unmarshal(body, &list); err != nil {
		t.Fatal(err)
	}
	names := map[string]bool{}
	for _, tl := range list.Result.Tools {
		names[tl.Name] = true
	}
	for _, want := range []string{"kiro_run", "kiro_status", "kiro_result", "kiro_cancel", "kiro_list"} {
		if !names[want] {
			t.Fatalf("tools/list missing %s: %v", want, names)
		}
	}

	// notifications get 202 and no body
	resp, body = postRPC(t, ts.URL, testToken, map[string]any{"jsonrpc": "2.0", "method": "notifications/initialized"})
	if resp.StatusCode != http.StatusAccepted || len(body) != 0 {
		t.Fatalf("notification: %d %q", resp.StatusCode, body)
	}
}

func TestRunLifecycle(t *testing.T) {
	_, ts := newTestServer(t, "")
	defer ts.Close()

	doc, isErr := callTool(t, ts.URL, 1, "kiro_run", map[string]any{
		"prompt":       "say hello",
		"trust_tools":  "read,grep_search",
		"wait_seconds": 10,
	})
	if isErr {
		t.Fatalf("kiro_run isError: %v", doc)
	}
	id, _ := doc["job_id"].(string)
	if len(id) != 24 {
		t.Fatalf("bad job_id %q", id)
	}
	if doc["status"] != statusDone {
		t.Fatalf("expected done after wait, got %v", doc)
	}
	out, _ := doc["output"].(string)
	if !strings.Contains(out, "fake-kiro") || !strings.Contains(out, "say hello") {
		t.Fatalf("output: %q", out)
	}
	if !strings.Contains(out, "[chat] [--no-interactive] [--trust-tools=read,grep_search] [say hello]") {
		t.Fatalf("args shape wrong: %q", out)
	}
	if doc["exit_code"] != float64(0) {
		t.Fatalf("exit_code: %v", doc["exit_code"])
	}

	got, isErr := callTool(t, ts.URL, 2, "kiro_result", map[string]any{"job_id": id, "wait_seconds": 0})
	if isErr {
		t.Fatalf("kiro_result isError: %v", got)
	}
	if got["status"] != statusDone || !strings.Contains(got["output"].(string), "say hello") {
		t.Fatalf("result: %v", got)
	}
	if got["output_more"] != false {
		t.Fatalf("unexpected output_more: %v", got["output_more"])
	}

	lst, isErr := callTool(t, ts.URL, 3, "kiro_list", map[string]any{"limit": 5})
	if isErr {
		t.Fatalf("kiro_list: %v", lst)
	}
	if lst["count"] != float64(1) {
		t.Fatalf("list count: %v", lst)
	}
}

func TestRunRejectsBadArguments(t *testing.T) {
	_, ts := newTestServer(t, "")
	defer ts.Close()

	for _, tc := range []struct {
		name string
		args map[string]any
		want string
	}{
		{"empty prompt", map[string]any{"prompt": "   "}, "missing_prompt"},
		{"bad trust_tools", map[string]any{"prompt": "hi", "trust_tools": "read; rm -rf /"}, "bad_trust_tools"},
		{"too large", map[string]any{"prompt": strings.Repeat("x", maxPromptBytes+1)}, "prompt_too_large"},
	} {
		doc, isErr := callTool(t, ts.URL, 1, "kiro_run", tc.args)
		if !isErr {
			t.Fatalf("%s: expected isError, got %v", tc.name, doc)
		}
		if doc["error"] != tc.want {
			t.Fatalf("%s: error=%v want %s", tc.name, doc["error"], tc.want)
		}
	}
}

func TestAsyncAndResultWait(t *testing.T) {
	cli := writeFakeCLI(t, `sleep 0.6; printf 'slow-done\n'`)
	_, ts := newTestServer(t, cli)
	defer ts.Close()

	doc, isErr := callTool(t, ts.URL, 1, "kiro_run", map[string]any{"prompt": "slow", "wait_seconds": 0})
	if isErr {
		t.Fatalf("kiro_run: %v", doc)
	}
	id := doc["job_id"].(string)
	if st := doc["status"].(string); st != statusQueued && st != statusRunning {
		t.Fatalf("expected queued/running immediately, got %s", st)
	}
	// pending result before completion
	pend, isErr := callTool(t, ts.URL, 2, "kiro_result", map[string]any{"job_id": id, "wait_seconds": 0})
	if isErr {
		t.Fatalf("pending result: %v", pend)
	}
	if pend["pending"] != true {
		t.Fatalf("expected pending:true, got %v", pend)
	}
	// long poll gets the output
	done, isErr := callTool(t, ts.URL, 3, "kiro_result", map[string]any{"job_id": id, "wait_seconds": 10})
	if isErr {
		t.Fatalf("final result: %v", done)
	}
	if done["status"] != statusDone || !strings.Contains(done["output"].(string), "slow-done") {
		t.Fatalf("final: %v", done)
	}
	if pending, ok := done["pending"]; ok && pending == true {
		t.Fatalf("pending set on terminal job: %v", done)
	}
}

func TestCancel(t *testing.T) {
	cli := writeFakeCLI(t, `sleep 30; printf 'never\n'`)
	_, ts := newTestServer(t, cli)
	defer ts.Close()

	doc, isErr := callTool(t, ts.URL, 1, "kiro_run", map[string]any{"prompt": "hang"})
	if isErr {
		t.Fatalf("kiro_run: %v", doc)
	}
	id := doc["job_id"].(string)
	// Wait until Running so the process is actually spawned.
	deadline := time.Now().Add(5 * time.Second)
	for {
		st, _ := callTool(t, ts.URL, 2, "kiro_status", map[string]any{"job_id": id})
		if st["status"] == statusRunning {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("job never started: %v", st)
		}
		time.Sleep(20 * time.Millisecond)
	}
	c, isErr := callTool(t, ts.URL, 3, "kiro_cancel", map[string]any{"job_id": id})
	if isErr {
		t.Fatalf("kiro_cancel: %v", c)
	}
	if c["status"] != statusCanceled {
		t.Fatalf("expected canceled, got %v", c)
	}
}

func TestFailureExitCode(t *testing.T) {
	cli := writeFakeCLI(t, `echo 'boom: missing credential' >&2; exit 7`)
	_, ts := newTestServer(t, cli)
	defer ts.Close()

	doc, isErr := callTool(t, ts.URL, 1, "kiro_run", map[string]any{"prompt": "fail", "wait_seconds": 10})
	if isErr {
		t.Fatalf("kiro_run: %v", doc)
	}
	if doc["status"] != statusFailed {
		t.Fatalf("expected failed, got %v", doc)
	}
	if doc["exit_code"] != float64(7) {
		t.Fatalf("exit_code: %v", doc["exit_code"])
	}
	if !strings.Contains(doc["error"].(string), "exit status 7") {
		t.Fatalf("error: %v", doc["error"])
	}
	if !strings.Contains(doc["output"].(string), "boom: missing credential") {
		t.Fatalf("stderr not captured: %v", doc["output"])
	}
}

func TestOutputTruncation(t *testing.T) {
	cli := writeFakeCLI(t, `i=0; while [ $i -lt 200 ]; do printf '0123456789'; i=$((i+1)); done; printf '\n'`)
	s, ts := newTestServer(t, cli)
	defer ts.Close()
	s.cfg.MaxOutputBytes = 512
	// restart the manager with the small cap: easiest is a fresh manager
	mgr, err := NewManager(s.cfg.StateDir, cli, 2, 512, time.Hour, 32<<20)
	if err != nil {
		t.Fatal(err)
	}
	s.mgr = mgr

	doc, isErr := callTool(t, ts.URL, 1, "kiro_run", map[string]any{"prompt": "big", "wait_seconds": 10})
	if isErr {
		t.Fatalf("kiro_run: %v", doc)
	}
	if doc["status"] != statusDone || doc["output_truncated"] != true {
		t.Fatalf("expected truncated done job: %v", doc)
	}
	if doc["output_bytes"].(float64) != 512 {
		t.Fatalf("output_bytes: %v", doc["output_bytes"])
	}
	// max_bytes cap on read
	id := doc["job_id"].(string)
	res, isErr := callTool(t, ts.URL, 2, "kiro_result", map[string]any{"job_id": id, "wait_seconds": 0, "max_bytes": 1024})
	if isErr {
		t.Fatalf("kiro_result: %v", res)
	}
	if len(res["output"].(string)) != 512 {
		t.Fatalf("output length: %d", len(res["output"].(string)))
	}
}

func TestUnknownAndBadJobIDs(t *testing.T) {
	_, ts := newTestServer(t, "")
	defer ts.Close()

	for _, name := range []string{"kiro_status", "kiro_result", "kiro_cancel"} {
		doc, isErr := callTool(t, ts.URL, 1, name, map[string]any{"job_id": "deadbeefdeadbeefdeadbeef"})
		if !isErr || doc["error"] != "job_not_found" {
			t.Fatalf("%s unknown: %v", name, doc)
		}
		doc, isErr = callTool(t, ts.URL, 2, name, map[string]any{"job_id": "../../etc/passwd"})
		if !isErr || doc["error"] != "job_not_found" {
			t.Fatalf("%s traversal: %v", name, doc)
		}
	}
	// unknown tool is a protocol error (-32602)
	_, body := postRPC(t, ts.URL, testToken, map[string]any{
		"jsonrpc": "2.0", "id": 3, "method": "tools/call",
		"params": map[string]any{"name": "nope", "arguments": map[string]any{}},
	})
	var out struct {
		Error map[string]any `json:"error"`
	}
	if err := json.Unmarshal(body, &out); err != nil || out.Error == nil || out.Error["code"] != float64(-32602) {
		t.Fatalf("unknown tool: %s", body)
	}
	// unknown method
	_, body = postRPC(t, ts.URL, testToken, map[string]any{"jsonrpc": "2.0", "id": 4, "method": "nope/nope"})
	out.Error = nil
	if err := json.Unmarshal(body, &out); err != nil || out.Error == nil || out.Error["code"] != float64(-32601) {
		t.Fatalf("unknown method: %s", body)
	}
}

func TestRestartMarksInterrupted(t *testing.T) {
	dir := t.TempDir()
	cli := writeFakeCLI(t, `sleep 2; printf 'ok\n'`)
	m1, err := NewManager(dir, cli, 1, 1<<20, time.Hour, 32<<20)
	if err != nil {
		t.Fatal(err)
	}
	j, err := m1.Start(runOptions{Prompt: "run", Timeout: 10 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	// Simulate a crash while the job is still marked running: copy the record
	// and rewrite it as running, then load a new manager over the same dir.
	j.Status = statusRunning
	b, _ := json.MarshalIndent(j, "", "  ")
	if err := os.WriteFile(filepath.Join(dir, "jobs", j.ID, "job.json"), b, 0o600); err != nil {
		t.Fatal(err)
	}
	m2, err := NewManager(dir, cli, 1, 1<<20, time.Hour, 32<<20)
	if err != nil {
		t.Fatal(err)
	}
	got := m2.Get(j.ID)
	if got == nil || got.Status != statusFailed || !strings.Contains(got.Error, "interrupted") {
		t.Fatalf("expected interrupted: %+v", got)
	}
	// wait out the original runner so it does not touch the temp dir after cleanup
	_ = m1.Wait(j.ID, 5*time.Second)
}

func TestGC(t *testing.T) {
	dir := t.TempDir()
	cli := writeFakeCLI(t, `printf 'ok\n'`)
	m, err := NewManager(dir, cli, 1, 1<<20, time.Millisecond, 32<<20)
	if err != nil {
		t.Fatal(err)
	}
	j, err := m.Start(runOptions{Prompt: "gc", Timeout: 10 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	m.Wait(j.ID, 5*time.Second)
	time.Sleep(5 * time.Millisecond)
	name, bytes := m.GC()
	if name != 1 || bytes <= 0 {
		t.Fatalf("gc: removed=%d bytes=%d", name, bytes)
	}
	if m.Get(j.ID) != nil {
		t.Fatal("job still present after GC")
	}
}

func TestBuildArgs(t *testing.T) {
	got := buildArgs(runOptions{Prompt: "p", TrustAllTools: true, TrustTools: "read", Agent: "reviewer", Model: "claude-sonnet-4.5", V3: true, Cloud: true})
	want := []string{"chat", "--no-interactive", "--v3", "--cloud", "--trust-all-tools", "--trust-tools=read", "--agent", "reviewer", "--model", "claude-sonnet-4.5", "p"}
	if strings.Join(got, "|") != strings.Join(want, "|") {
		t.Fatalf("args: %v want %v", got, want)
	}
	got = buildArgs(runOptions{Prompt: "p"})
	if strings.Join(got, "|") != "chat|--no-interactive|p" {
		t.Fatalf("minimal args: %v", got)
	}
}

func TestBadAgentModel(t *testing.T) {
	_, ts := newTestServer(t, "")
	defer ts.Close()
	for _, tc := range []struct {
		args map[string]any
		want string
	}{
		{map[string]any{"prompt": "hi", "agent": "--trust-all-tools"}, "bad_agent"},
		{map[string]any{"prompt": "hi", "model": "a b"}, "bad_model"},
	} {
		doc, isErr := callTool(t, ts.URL, 1, "kiro_run", tc.args)
		if !isErr || doc["error"] != tc.want {
			t.Fatalf("%v: %v", tc.args, doc)
		}
	}
}

func TestNewServerRequiresToken(t *testing.T) {
	cfg := loadConfig()
	_ = cfg
	if _, err := newServer(Config{StateDir: t.TempDir(), KiroCLI: "kiro-cli"}); err == nil {
		t.Fatal("expected error without KIRO_MCP_TOKEN")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_ = ctx
}
