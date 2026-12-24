// kiro-mcp — an async, bearer-authenticated MCP gateway in front of kiro-cli.
//
// One host (lumi), one binary, one public name (mcp-kiro.bountystash.com).
// Every kiro-cli run is a job: kiro_run returns a job_id immediately, kiro_status
// / kiro_result poll it, kiro_cancel stops it. State lives on tmpfs.
package main

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"
)

// version is stamped by the release build (-X main.version=<tag sans v>).
var version = "dev"

const (
	defaultPort        = "8092"
	defaultStateDir    = "/dev/shm/kiro-mcp"
	defaultJobTimeout  = 15 * time.Minute
	defaultOutputBytes = 2 << 20 // 2 MiB of kiro-cli output per job
	defaultJobTTL      = 24 * time.Hour
	defaultJobMaxTotal = 64 << 20 // 64 MiB across the job store
	defaultGCInterval  = 15 * time.Minute
	maxPromptBytes     = 100_000
	maxWaitSeconds     = 120
	maxResultBytes     = 1 << 20
	defaultResultBytes = 64 << 10
	maxListLimit       = 100
)

// Config is the process configuration, read from the environment.
type Config struct {
	Port           string
	StateDir       string
	Token          string
	APIKey         string
	KiroCLI        string
	MaxConcurrent  int
	JobTimeout     time.Duration
	MaxOutputBytes int64
	JobTTL         time.Duration
	JobMaxTotal    int64
	GCInterval     time.Duration
	PublicURL      string
}

type Server struct {
	cfg          Config
	mgr          *Manager
	kiroPath     string
	kiroCLIFound bool
	startedAt    time.Time
}

func envOr(k, def string) string {
	if v := strings.TrimSpace(os.Getenv(k)); v != "" {
		return v
	}
	return def
}

func envInt(k string, def int) int {
	if v := strings.TrimSpace(os.Getenv(k)); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			return n
		}
	}
	return def
}

func envDuration(k string, def time.Duration) time.Duration {
	if v := strings.TrimSpace(os.Getenv(k)); v != "" {
		if d, err := time.ParseDuration(v); err == nil {
			return d
		}
	}
	return def
}

func envBytes(k string, def int64) int64 {
	if v := strings.TrimSpace(os.Getenv(k)); v != "" {
		if n, err := strconv.ParseInt(v, 10, 64); err == nil {
			return n
		}
	}
	return def
}

func loadConfig() Config {
	cli := envOr("KIRO_CLI", "kiro-cli")
	return Config{
		Port:           envOr("PORT", defaultPort),
		StateDir:       envOr("STATE_DIR", defaultStateDir),
		Token:          strings.TrimSpace(os.Getenv("KIRO_MCP_TOKEN")),
		APIKey:         strings.TrimSpace(os.Getenv("KIRO_API_KEY")),
		KiroCLI:        cli,
		MaxConcurrent:  envInt("MAX_CONCURRENT", 2),
		JobTimeout:     envDuration("JOB_TIMEOUT", defaultJobTimeout),
		MaxOutputBytes: envBytes("JOB_MAX_OUTPUT_BYTES", defaultOutputBytes),
		JobTTL:         envDuration("JOB_TTL", defaultJobTTL),
		JobMaxTotal:    envBytes("JOB_MAX_BYTES", defaultJobMaxTotal),
		GCInterval:     envDuration("GC_INTERVAL", defaultGCInterval),
		PublicURL:      envOr("PUBLIC_URL", "https://mcp-kiro.bountystash.com"),
	}
}

// ---- JSON-RPC wire types -------------------------------------------------

type jsonRPC struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params"`
}

type toolsListResult struct {
	Tools []map[string]any `json:"tools"`
}

func toolResult(text string) map[string]any {
	return map[string]any{
		"content": []map[string]string{{"type": "text", "text": text}},
	}
}

func toolError(text string) map[string]any {
	return map[string]any{
		"content": []map[string]string{{"type": "text", "text": text}},
		"isError": true,
	}
}

func toolErrorJSON(code string, extra map[string]any) map[string]any {
	m := map[string]any{"status": "error", "error": code}
	for k, v := range extra {
		m[k] = v
	}
	b, _ := json.Marshal(m)
	return toolError(string(b))
}

func rpcErr(code int, msg string) map[string]any {
	return map[string]any{"code": code, "message": msg}
}

func jsonResp(w http.ResponseWriter, v any, status int) {
	w.Header().Set("content-type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

// ---- auth ----------------------------------------------------------------

// authorized accepts the token three ways, matching fleet-mcp: Authorization:
// Bearer <tok>, X-Kiro-Token: <tok>, or ?token=<tok> on the URL.
func (s *Server) authorized(r *http.Request) bool {
	tok := ""
	if h := r.Header.Get("Authorization"); len(h) > 7 && strings.EqualFold(h[:7], "Bearer ") {
		tok = strings.TrimSpace(h[7:])
	}
	if tok == "" {
		tok = strings.TrimSpace(r.Header.Get("X-Kiro-Token"))
	}
	if tok == "" {
		tok = strings.TrimSpace(r.URL.Query().Get("token"))
	}
	if tok == "" || s.cfg.Token == "" {
		return false
	}
	return subtle.ConstantTimeCompare([]byte(tok), []byte(s.cfg.Token)) == 1
}

func (s *Server) requireAuth(w http.ResponseWriter, r *http.Request) bool {
	if s.authorized(r) {
		return true
	}
	w.Header().Set("WWW-Authenticate", `Bearer realm="kiro-mcp"`)
	jsonResp(w, map[string]any{
		"error": "unauthorized",
		"hint":  "Authorization: Bearer <KIRO_MCP_TOKEN>, X-Kiro-Token: <token>, or ?token=<token>",
	}, http.StatusUnauthorized)
	return false
}

// ---- health --------------------------------------------------------------

type healthDoc struct {
	Service       string         `json:"service"`
	Status        string         `json:"status"`
	Version       string         `json:"version"`
	Auth          string         `json:"auth"`
	PublicURL     string         `json:"public_url"`
	StateDir      string         `json:"state_dir"`
	KiroCLI       string         `json:"kiro_cli"`
	KiroCLIFound  bool           `json:"kiro_cli_found"`
	KiroCLIVer    string         `json:"kiro_cli_version,omitempty"`
	APIKeyPresent bool           `json:"api_key_present"`
	UptimeSeconds int64          `json:"uptime_seconds"`
	ServerTime    string         `json:"server_time"`
	Jobs          map[string]int `json:"jobs"`
	How           string         `json:"how"`
	GC            map[string]any `json:"gc"`
}

func (s *Server) health() healthDoc {
	st := "ok"
	if !s.kiroCLIFound {
		st = "degraded"
	}
	return healthDoc{
		Service:       "kiro-mcp",
		Status:        st,
		Version:       version,
		Auth:          "bearer",
		PublicURL:     s.cfg.PublicURL,
		StateDir:      s.cfg.StateDir,
		KiroCLI:       s.kiroPath,
		KiroCLIFound:  s.kiroCLIFound,
		APIKeyPresent: s.cfg.APIKey != "",
		UptimeSeconds: int64(time.Since(s.startedAt).Seconds()),
		ServerTime:    time.Now().UTC().Format(time.RFC3339),
		Jobs:          s.mgr.Stats(),
		How:           "POST JSON-RPC 2.0 to / with Authorization: Bearer <token>: initialize / tools/list / tools/call",
		GC: map[string]any{
			"ttl":                      s.cfg.JobTTL.String(),
			"max_bytes":                s.cfg.JobMaxTotal,
			"interval":                 s.cfg.GCInterval.String(),
			"per_job_max_output_bytes": s.cfg.MaxOutputBytes,
		},
	}
}

// ---- MCP tool argument shapes ---------------------------------------------

type runArgs struct {
	Prompt         string `json:"prompt"`
	TrustTools     string `json:"trust_tools"`
	TrustAllTools  bool   `json:"trust_all_tools"`
	Agent          string `json:"agent"`
	Model          string `json:"model"`
	V3             bool   `json:"v3"`
	Cloud          bool   `json:"cloud"`
	Repo           string `json:"repo"`
	ResumeID       string `json:"resume_id"`
	TimeoutSeconds int    `json:"timeout_seconds"`
	WaitSeconds    int    `json:"wait_seconds"`
}

type resumeArgs struct {
	SessionID      string `json:"session_id"`
	Prompt         string `json:"prompt"`
	WaitSeconds    int    `json:"wait_seconds"`
	TimeoutSeconds int    `json:"timeout_seconds"`
	TrustTools     string `json:"trust_tools"`
	TrustAllTools  bool   `json:"trust_all_tools"`
}

type jobRef struct {
	JobID string `json:"job_id"`
}

type resultArgs struct {
	JobID       string `json:"job_id"`
	WaitSeconds *int   `json:"wait_seconds"`
	MaxBytes    int64  `json:"max_bytes"`
}

type listArgs struct {
	Limit  int    `json:"limit"`
	Status string `json:"status"`
}

// jobView is the JSON a tool returns: the persisted job plus optional output.
type jobView struct {
	*Job
	Output   *string `json:"output,omitempty"`
	Pending  *bool   `json:"pending,omitempty"`
	MoreData *bool   `json:"output_more,omitempty"`
}

func viewOf(j *Job) jobView { return jobView{Job: j} }

func clampInt(v, lo, hi int) int {
	if v < lo {
		return lo
	}
	if v > hi {
		return hi
	}
	return v
}

// startAndView starts a job and, when wait > 0, waits for it — including the
// output text when the job finished within the wait.
func (s *Server) startAndView(o runOptions, wait time.Duration) (any, map[string]any) {
	j, err := s.mgr.Start(o)
	if err != nil {
		return toolErrorJSON("start_failed", map[string]any{"detail": err.Error()}), nil
	}
	v := viewOf(j)
	if wait > 0 {
		if done := s.mgr.Wait(j.ID, wait); done != nil {
			v = viewOf(done)
			if done.Terminal() {
				if text, _, err := s.resultText(done.ID, defaultResultBytes); err == nil {
					v.Output = &text
				}
			} else {
				p := true
				v.Pending = &p
				if v.SessionID == "" {
					if sid := s.mgr.SessionHint(j.ID); sid != "" {
						v.SessionID = sid
					}
				}
			}
		}
	}
	b, _ := json.Marshal(v)
	return toolResult(string(b)), nil
}

// resultText is the human-facing output of a job: the stream-json finalText
// (or the streamed agent chunks), falling back to the raw log.
func (s *Server) resultText(id string, maxBytes int64) (string, bool, error) {
	raw, more, err := s.mgr.ReadOutput(id, maxBytes)
	if err != nil {
		return "", false, err
	}
	return parseStream(raw).Output(raw), more, nil
}

// engineFor picks the kiro-cli engine. Under API-key auth the default is pinned
// to v2 (the --v2 flag is passed), and an explicit v3:true is refused: the v3
// engine rejects API-key credentials. Cloud/repo sessions are V3-only inside
// kiro-cli (--v2 conflicts with --cloud), so they carry no engine flag, and a
// resumed session keeps the engine it was created with.
func (s *Server) engineFor(a runArgs) (string, map[string]any) {
	if a.V3 {
		if s.cfg.APIKey != "" {
			return "", toolErrorJSON("v3_rejected_with_api_key", map[string]any{
				"detail": "the v3 engine rejects API-key auth; leave v3 unset (v2 is the default under KIRO_API_KEY). For a Kiro cloud session pass repo (or cloud) instead — cloud sessions run on V3 automatically.",
			})
		}
		return "v3", nil
	}
	if a.Repo != "" || a.Cloud || a.ResumeID != "" {
		return "", nil
	}
	if s.cfg.APIKey != "" {
		return "v2", nil
	}
	return "", nil
}

func (s *Server) toolRun(raw json.RawMessage) (any, map[string]any) {
	var a runArgs
	if err := json.Unmarshal(raw, &a); err != nil {
		return toolErrorJSON("bad_arguments", map[string]any{"detail": err.Error()}), nil
	}
	prompt := strings.TrimSpace(a.Prompt)
	if prompt == "" {
		return toolErrorJSON("missing_prompt", map[string]any{"detail": "prompt is required and must be non-empty"}), nil
	}
	if len(prompt) > maxPromptBytes {
		return toolErrorJSON("prompt_too_large", map[string]any{"bytes": len(prompt), "max_bytes": maxPromptBytes}), nil
	}
	if a.TrustTools != "" && !trustToolsRe.MatchString(a.TrustTools) {
		return toolErrorJSON("bad_trust_tools", map[string]any{"detail": "trust_tools must match [a-z0-9_,-]{1,200}, e.g. \"read,grep_search\""}), nil
	}
	if a.Agent != "" && !nameArgRe.MatchString(a.Agent) {
		return toolErrorJSON("bad_agent", map[string]any{"detail": "agent must match [A-Za-z0-9][A-Za-z0-9._/@:-]{0,79}"}), nil
	}
	if a.Model != "" && !nameArgRe.MatchString(a.Model) {
		return toolErrorJSON("bad_model", map[string]any{"detail": "model must match [A-Za-z0-9][A-Za-z0-9._/@:-]{0,79}"}), nil
	}
	if a.Repo != "" && !repoRe.MatchString(a.Repo) {
		return toolErrorJSON("bad_repo", map[string]any{"detail": "repo must be \"name\" or \"owner/name\" (up to 5 comma-separated), e.g. \"shaoyanji/nixconfig\""}), nil
	}
	if a.ResumeID != "" && !sessionIDRe.MatchString(a.ResumeID) {
		return toolErrorJSON("bad_resume_id", map[string]any{"detail": "resume_id must look like a Kiro session id ([A-Za-z0-9][A-Za-z0-9_-]{7,63})"}), nil
	}
	engine, engErr := s.engineFor(a)
	if engErr != nil {
		return engErr, nil
	}
	timeout := s.cfg.JobTimeout
	if a.TimeoutSeconds > 0 {
		timeout = time.Duration(clampInt(a.TimeoutSeconds, 10, 3600)) * time.Second
	}
	wait := time.Duration(clampInt(a.WaitSeconds, 0, maxWaitSeconds)) * time.Second

	return s.startAndView(runOptions{
		Prompt:        prompt,
		TrustTools:    a.TrustTools,
		TrustAllTools: a.TrustAllTools,
		Agent:         a.Agent,
		Model:         a.Model,
		Engine:        engine,
		Cloud:         a.Cloud,
		Repo:          a.Repo,
		ResumeID:      a.ResumeID,
		Timeout:       timeout,
	}, wait)
}

// toolResume continues an existing Kiro session (local or cloud repo): it is
// kiro_run with resume_id set to session_id.
func (s *Server) toolResume(raw json.RawMessage) (any, map[string]any) {
	var a resumeArgs
	if err := json.Unmarshal(raw, &a); err != nil {
		return toolErrorJSON("bad_arguments", map[string]any{"detail": err.Error()}), nil
	}
	sid := strings.TrimSpace(a.SessionID)
	if sid == "" {
		return toolErrorJSON("missing_session_id", map[string]any{"detail": "session_id is required — the session_id a previous kiro_run / kiro_resume returned"}), nil
	}
	if !sessionIDRe.MatchString(sid) {
		return toolErrorJSON("bad_session_id", map[string]any{"detail": "session_id must match [A-Za-z0-9][A-Za-z0-9_-]{7,63}"}), nil
	}
	prompt := strings.TrimSpace(a.Prompt)
	if prompt == "" {
		return toolErrorJSON("missing_prompt", map[string]any{"detail": "prompt is required and must be non-empty"}), nil
	}
	if len(prompt) > maxPromptBytes {
		return toolErrorJSON("prompt_too_large", map[string]any{"bytes": len(prompt), "max_bytes": maxPromptBytes}), nil
	}
	if a.TrustTools != "" && !trustToolsRe.MatchString(a.TrustTools) {
		return toolErrorJSON("bad_trust_tools", map[string]any{"detail": "trust_tools must match [a-z0-9_,-]{1,200}, e.g. \"read,grep_search\""}), nil
	}
	timeout := s.cfg.JobTimeout
	if a.TimeoutSeconds > 0 {
		timeout = time.Duration(clampInt(a.TimeoutSeconds, 10, 3600)) * time.Second
	}
	wait := time.Duration(clampInt(a.WaitSeconds, 0, maxWaitSeconds)) * time.Second

	return s.startAndView(runOptions{
		Prompt:        prompt,
		TrustTools:    a.TrustTools,
		TrustAllTools: a.TrustAllTools,
		ResumeID:      sid,
		Timeout:       timeout,
	}, wait)
}

func (s *Server) toolStatus(raw json.RawMessage) (any, map[string]any) {
	var a jobRef
	if err := json.Unmarshal(raw, &a); err != nil || strings.TrimSpace(a.JobID) == "" {
		return toolErrorJSON("missing_job_id", map[string]any{"detail": "job_id is required"}), nil
	}
	j := s.mgr.Get(strings.TrimSpace(a.JobID))
	if j == nil {
		return toolErrorJSON("job_not_found", map[string]any{"job_id": a.JobID}), nil
	}
	if j.SessionID == "" {
		if sid := s.mgr.SessionHint(j.ID); sid != "" {
			j.SessionID = sid
		}
	}
	b, _ := json.Marshal(viewOf(j))
	return toolResult(string(b)), nil
}

func (s *Server) toolResult(raw json.RawMessage) (any, map[string]any) {
	var a resultArgs
	if err := json.Unmarshal(raw, &a); err != nil || strings.TrimSpace(a.JobID) == "" {
		return toolErrorJSON("missing_job_id", map[string]any{"detail": "job_id is required"}), nil
	}
	wait := 30 * time.Second
	if a.WaitSeconds != nil {
		wait = time.Duration(clampInt(*a.WaitSeconds, 0, maxWaitSeconds)) * time.Second
	}
	maxBytes := a.MaxBytes
	if maxBytes <= 0 {
		maxBytes = defaultResultBytes
	}
	maxBytes = int64(clampInt(int(maxBytes), 1024, maxResultBytes))

	j := s.mgr.Wait(strings.TrimSpace(a.JobID), wait)
	if j == nil {
		return toolErrorJSON("job_not_found", map[string]any{"job_id": a.JobID}), nil
	}
	if j.SessionID == "" {
		if sid := s.mgr.SessionHint(j.ID); sid != "" {
			j.SessionID = sid
		}
	}
	v := viewOf(j)
	if !j.Terminal() {
		p := true
		v.Pending = &p
		b, _ := json.Marshal(v)
		return toolResult(string(b)), nil
	}
	out, more, err := s.resultText(j.ID, maxBytes)
	if err != nil {
		return toolErrorJSON("output_read_failed", map[string]any{"job_id": j.ID, "detail": err.Error()}), nil
	}
	v.Output = &out
	v.MoreData = &more
	b, _ := json.Marshal(v)
	return toolResult(string(b)), nil
}

func (s *Server) toolCancel(raw json.RawMessage) (any, map[string]any) {
	var a jobRef
	if err := json.Unmarshal(raw, &a); err != nil || strings.TrimSpace(a.JobID) == "" {
		return toolErrorJSON("missing_job_id", map[string]any{"detail": "job_id is required"}), nil
	}
	j := s.mgr.Cancel(strings.TrimSpace(a.JobID))
	if j == nil {
		return toolErrorJSON("job_not_found", map[string]any{"job_id": a.JobID}), nil
	}
	// Give the runner a moment to record the terminal state.
	if !j.Terminal() {
		if done := s.mgr.Wait(j.ID, 5*time.Second); done != nil {
			j = done
		}
	}
	b, _ := json.Marshal(viewOf(j))
	return toolResult(string(b)), nil
}

func (s *Server) toolList(raw json.RawMessage) (any, map[string]any) {
	var a listArgs
	_ = json.Unmarshal(raw, &a)
	limit := a.Limit
	if limit <= 0 {
		limit = 20
	}
	limit = clampInt(limit, 1, maxListLimit)
	st := strings.TrimSpace(a.Status)
	if st != "" && st != statusQueued && st != statusRunning && st != statusDone && st != statusFailed && st != statusCanceled {
		return toolErrorJSON("bad_status", map[string]any{"detail": "status must be queued|running|done|failed|canceled"}), nil
	}
	jobs := s.mgr.List(limit, st)
	views := make([]jobView, 0, len(jobs))
	for _, j := range jobs {
		views = append(views, viewOf(j))
	}
	b, _ := json.Marshal(map[string]any{"count": len(views), "jobs": views})
	return toolResult(string(b)), nil
}

// ---- MCP dispatch --------------------------------------------------------

func (s *Server) handle(method string, params json.RawMessage) (any, map[string]any) {
	switch method {
	case "initialize":
		pv := "2024-11-05"
		var p struct {
			ProtocolVersion string `json:"protocolVersion"`
		}
		_ = json.Unmarshal(params, &p)
		switch p.ProtocolVersion {
		case "2024-11-05", "2025-03-26", "2025-06-18", "2025-11-25":
			pv = p.ProtocolVersion
		}
		return map[string]any{
			"protocolVersion": pv,
			"capabilities":    map[string]any{"tools": map[string]any{}},
			"serverInfo":      map[string]any{"name": "kiro-mcp", "version": version},
			"instructions": "kiro-mcp is an async gateway to Kiro CLI. Tools: kiro_run (start a headless kiro-cli chat job; returns a job_id and, once " +
				"the turn finishes, session_id; optional repo runs a Kiro cloud repo session), kiro_resume (continue an existing session by session_id — " +
				"chain follow-up turns with it), kiro_status (job state + session_id), kiro_result (poll up to wait_seconds for the final output, then " +
				"read it), kiro_cancel, kiro_list. Auth: Authorization: Bearer <KIRO_MCP_TOKEN>, X-Kiro-Token: <token> or ?token=<token>. Under " +
				"API-key auth plain runs are pinned to the v2 engine (v3:true is refused); repo/cloud sessions run on Kiro's V3 cloud engine " +
				"automatically and keep their engine when resumed. Jobs are isolated in a scratch working directory and capped at 15 minutes by " +
				"default. Prefer kiro_run then poll kiro_result instead of holding one call open for minutes.",
		}, nil
	case "ping":
		return map[string]any{}, nil
	case "tools/list":
		return toolsListResult{Tools: []map[string]any{
			{
				"name": "kiro_run",
				"description": "Start an async Kiro CLI run (kiro-cli chat --no-interactive, stream-json). Returns a job object with job_id immediately; " +
					"status is queued or running until the job finishes, then the job carries session_id and the output is the final answer text. " +
					"Optional wait_seconds (0-120) blocks for that long and, if the job finishes, includes output + session_id. Optional repo " +
					"(owner/name) opens a Kiro cloud repo session (implies cloud; returns a session_id that kiro_resume continues), resume_id " +
					"(continue a session directly), trust_tools (--trust-tools=read,grep_search), trust_all_tools, agent, model, cloud (--cloud " +
					"sandbox), timeout_seconds (10-3600, default 900). The engine is v2 under API-key auth (v3:true is refused); repo/cloud " +
					"sessions run on the V3 cloud engine automatically.",
				"inputSchema": map[string]any{
					"type": "object",
					"properties": map[string]any{
						"prompt":          map[string]any{"type": "string", "description": "The prompt / task text for Kiro. Required."},
						"trust_tools":     map[string]any{"type": "string", "description": "Optional. Comma-separated tool categories trusted for this run (kiro-cli --trust-tools=read,grep_search)."},
						"trust_all_tools": map[string]any{"type": "boolean", "description": "Optional. Pass --trust-all-tools to kiro-cli."},
						"agent":           map[string]any{"type": "string", "description": "Optional. Agent name (kiro-cli --agent NAME)."},
						"model":           map[string]any{"type": "string", "description": "Optional. Model id (kiro-cli --model NAME)."},
						"v3":              map[string]any{"type": "boolean", "description": "Optional. Pass --v3 (V3 agent engine). Refused while KIRO_API_KEY auth is in use; leave unset (v2 default) or use repo/cloud for a V3 cloud session."},
						"cloud":           map[string]any{"type": "boolean", "description": "Optional. Pass --cloud: a Kiro V3 cloud sandbox session (empty unless repo is given)."},
						"repo":            map[string]any{"type": "string", "description": "Optional. Repository to open in a Kiro cloud session: \"owner/name\" (or \"name\", comma-separated for several). Implies cloud; the returned session_id is what kiro_resume continues."},
						"resume_id":       map[string]any{"type": "string", "description": "Optional. Continue an existing Kiro session id (same as kiro_resume)."},
						"timeout_seconds": map[string]any{"type": "integer", "minimum": 10, "maximum": 3600, "description": "Optional. Wall-clock limit for the job; default 900."},
						"wait_seconds":    map[string]any{"type": "integer", "minimum": 0, "maximum": 120, "description": "Optional. Block up to this many seconds for completion before returning the job (default 0)."},
					},
					"required": []string{"prompt"},
				},
			},
			{
				"name": "kiro_resume",
				"description": "Continue an existing Kiro session (local or cloud repo): sends a follow-up prompt to session_id with " +
					"kiro-cli --resume-id. Returns a job object like kiro_run; the job's session_id stays the same, so chain turns by calling " +
					"kiro_resume again. The session keeps the engine and working context it was created with (a cloud repo session stays on its " +
					"cloned repo).",
				"inputSchema": map[string]any{
					"type": "object",
					"properties": map[string]any{
						"session_id":      map[string]any{"type": "string", "description": "The session_id returned by a previous kiro_run / kiro_resume. Required."},
						"prompt":          map[string]any{"type": "string", "description": "The follow-up prompt for this turn. Required."},
						"wait_seconds":    map[string]any{"type": "integer", "minimum": 0, "maximum": 120, "description": "Optional. Block up to this many seconds for completion before returning the job (default 0)."},
						"timeout_seconds": map[string]any{"type": "integer", "minimum": 10, "maximum": 3600, "description": "Optional. Wall-clock limit for the job; default 900."},
						"trust_tools":     map[string]any{"type": "string", "description": "Optional. Comma-separated tool categories trusted for this turn (kiro-cli --trust-tools=read,grep_search)."},
						"trust_all_tools": map[string]any{"type": "boolean", "description": "Optional. Pass --trust-all-tools to kiro-cli."},
					},
					"required": []string{"session_id", "prompt"},
				},
			},
			{
				"name":        "kiro_status",
				"description": "Show one kiro-mcp job: status (queued|running|done|failed|canceled), session_id, engine, repo, timings, exit_code, error, output size and truncation flag.",
				"inputSchema": map[string]any{
					"type": "object",
					"properties": map[string]any{
						"job_id": map[string]any{"type": "string", "description": "The job_id returned by kiro_run."},
					},
					"required": []string{"job_id"},
				},
			},
			{
				"name": "kiro_result",
				"description": "Fetch a job's result. Waits up to wait_seconds (0-120, default 30) for the job to finish; if it is still running " +
					"returns pending:true and the job state, otherwise returns the job (including session_id, engine, stop_reason) plus its output " +
					"— the final answer text from kiro-cli's stream-json (up to max_bytes, default 65536, max 1048576) — and output_more when " +
					"the log is longer.",
				"inputSchema": map[string]any{
					"type": "object",
					"properties": map[string]any{
						"job_id":       map[string]any{"type": "string", "description": "The job_id returned by kiro_run."},
						"wait_seconds": map[string]any{"type": "integer", "minimum": 0, "maximum": 120, "description": "Optional. Seconds to wait for completion; default 30, 0 returns immediately."},
						"max_bytes":    map[string]any{"type": "integer", "minimum": 1024, "maximum": 1048576, "description": "Optional. Maximum output bytes to return; default 65536."},
					},
					"required": []string{"job_id"},
				},
			},
			{
				"name":        "kiro_cancel",
				"description": "Cancel a queued or running kiro-mcp job (kills the kiro-cli process group).",
				"inputSchema": map[string]any{
					"type": "object",
					"properties": map[string]any{
						"job_id": map[string]any{"type": "string", "description": "The job_id to cancel."},
					},
					"required": []string{"job_id"},
				},
			},
			{
				"name":        "kiro_list",
				"description": "List recent kiro-mcp jobs, newest first, optionally filtered by status.",
				"inputSchema": map[string]any{
					"type": "object",
					"properties": map[string]any{
						"limit":  map[string]any{"type": "integer", "minimum": 1, "maximum": 100, "description": "Optional. Maximum jobs to return; default 20."},
						"status": map[string]any{"type": "string", "enum": []string{"queued", "running", "done", "failed", "canceled"}, "description": "Optional. Only jobs in this status."},
					},
					"required": []string{},
				},
			},
		}}, nil
	case "tools/call":
		var p struct {
			Name      string          `json:"name"`
			Arguments json.RawMessage `json:"arguments"`
		}
		if err := json.Unmarshal(params, &p); err != nil || p.Name == "" {
			return nil, rpcErr(-32602, "invalid params: name and arguments required")
		}
		args := p.Arguments
		if len(args) == 0 || string(args) == "null" {
			args = json.RawMessage(`{}`)
		}
		switch p.Name {
		case "kiro_run":
			return s.toolRun(args)
		case "kiro_resume":
			return s.toolResume(args)
		case "kiro_status":
			return s.toolStatus(args)
		case "kiro_result":
			return s.toolResult(args)
		case "kiro_cancel":
			return s.toolCancel(args)
		case "kiro_list":
			return s.toolList(args)
		default:
			return nil, rpcErr(-32602, "unknown tool: "+p.Name)
		}
	default:
		return nil, rpcErr(-32601, "method not found: "+method)
	}
}

// ---- HTTP wiring ---------------------------------------------------------

func (s *Server) newMux() *http.ServeMux {
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			w.Header().Set("Allow", "GET, HEAD")
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		if !s.requireAuth(w, r) {
			return
		}
		jsonResp(w, s.health(), 200)
	})
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/" {
			jsonResp(w, map[string]any{"error": "not_found", "hint": "POST JSON-RPC to /; GET /healthz"}, 404)
			return
		}
		if !s.requireAuth(w, r) {
			return
		}
		if r.Method == http.MethodGet {
			// Streamable HTTP clients probe with Accept: text/event-stream;
			// there is no server-initiated stream here, so answer 405.
			if strings.Contains(r.Header.Get("Accept"), "text/event-stream") {
				w.Header().Set("Allow", "POST")
				http.Error(w, "method not allowed: no SSE stream; POST JSON-RPC to /", http.StatusMethodNotAllowed)
				return
			}
			jsonResp(w, s.health(), 200)
			return
		}
		if r.Method != http.MethodPost {
			w.Header().Set("Allow", "POST")
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		body, err := io.ReadAll(io.LimitReader(r.Body, 4<<20))
		if err != nil {
			jsonResp(w, map[string]any{"jsonrpc": "2.0", "id": nil, "error": rpcErr(-32700, "read error")}, 400)
			return
		}
		var req jsonRPC
		if err := json.Unmarshal(body, &req); err != nil || req.Method == "" {
			jsonResp(w, map[string]any{"jsonrpc": "2.0", "id": nil, "error": rpcErr(-32700, "parse error")}, 400)
			return
		}
		if strings.HasPrefix(req.Method, "notifications/") {
			w.WriteHeader(http.StatusAccepted)
			return
		}
		log.Printf("rpc method=%s id=%s bytes=%d", req.Method, strings.TrimSpace(string(req.ID)), len(body))
		res, rerr := s.handle(req.Method, req.Params)
		if rerr != nil {
			jsonResp(w, map[string]any{"jsonrpc": "2.0", "id": req.ID, "error": rerr}, 200)
			return
		}
		if res == nil {
			w.WriteHeader(204)
			return
		}
		jsonResp(w, map[string]any{"jsonrpc": "2.0", "id": req.ID, "result": res}, 200)
	})
	return mux
}

func newServer(cfg Config) (*Server, error) {
	if cfg.Token == "" {
		return nil, errors.New("KIRO_MCP_TOKEN is required: refusing to start an unauthenticated gateway")
	}
	mgr, err := NewManager(cfg.StateDir, cfg.KiroCLI, cfg.MaxConcurrent, cfg.MaxOutputBytes, cfg.JobTTL, cfg.JobMaxTotal)
	if err != nil {
		return nil, err
	}
	s := &Server{cfg: cfg, mgr: mgr, startedAt: time.Now()}
	if p, err := exec.LookPath(cfg.KiroCLI); err == nil {
		s.kiroPath = p
		s.kiroCLIFound = true
	}
	return s, nil
}

func (s *Server) gcLoop(ctx context.Context) {
	s.mgr.GC()
	t := time.NewTicker(s.cfg.GCInterval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			s.mgr.GC()
		}
	}
}

func main() {
	cfg := loadConfig()
	log.SetFlags(log.LstdFlags | log.LUTC)
	log.Printf("kiro-mcp %s starting: port=%s state_dir=%s kiro_cli=%s", version, cfg.Port, cfg.StateDir, cfg.KiroCLI)
	if cfg.APIKey == "" {
		log.Printf("WARN: KIRO_API_KEY is empty; kiro-cli runs will fail unless a stored login exists")
	}
	s, err := newServer(cfg)
	if err != nil {
		log.Fatalf("FATAL: %v", err)
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	go s.gcLoop(ctx)

	srv := &http.Server{Addr: ":" + cfg.Port, Handler: s.newMux(), ReadHeaderTimeout: 10 * time.Second}
	go func() {
		<-ctx.Done()
		shCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(shCtx)
	}()
	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		fmt.Fprintf(os.Stderr, "listen: %v\n", err)
		os.Exit(1)
	}
}
