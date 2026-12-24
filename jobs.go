package main

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"sync"
	"syscall"
	"time"
)

// Job statuses. A job is created queued, becomes running once a concurrency
// slot is free and kiro-cli is spawned, and ends in done / failed / canceled.
const (
	statusQueued   = "queued"
	statusRunning  = "running"
	statusDone     = "done"
	statusFailed   = "failed"
	statusCanceled = "canceled"
)

var jobIDRe = regexp.MustCompile(`^[a-f0-9]{8,32}$`)

// trustToolsRe is the allow-list for --trust-tools: kiro-cli takes a comma
// separated list of tool categories (read, grep_search, execute_bash, ...).
var trustToolsRe = regexp.MustCompile(`^[a-z0-9_,-]{1,200}$`)

// nameArgRe validates --agent / --model values (single argv token, no flags).
var nameArgRe = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._/@:-]{0,79}$`)

// Job is the persisted record of one kiro-cli run. The prompt itself is not
// stored — only a bounded preview and its sha256.
type Job struct {
	ID              string     `json:"job_id"`
	Status          string     `json:"status"`
	PromptPreview   string     `json:"prompt_preview"`
	PromptSHA256    string     `json:"prompt_sha256"`
	PromptBytes     int        `json:"prompt_bytes"`
	Args            []string   `json:"args"`
	TimeoutSeconds  int        `json:"timeout_seconds"`
	CreatedAt       time.Time  `json:"created_at"`
	StartedAt       *time.Time `json:"started_at,omitempty"`
	FinishedAt      *time.Time `json:"finished_at,omitempty"`
	ExitCode        *int       `json:"exit_code,omitempty"`
	Error           string     `json:"error,omitempty"`
	OutputBytes     int64      `json:"output_bytes"`
	OutputTruncated bool       `json:"output_truncated"`
	DurationMS      int64      `json:"duration_ms"`
	PID             int        `json:"pid,omitempty"`
}

// Terminal reports whether the job has finished (successfully or not).
func (j *Job) Terminal() bool {
	return j.Status == statusDone || j.Status == statusFailed || j.Status == statusCanceled
}

// runOptions is what the caller asked for, already validated.
type runOptions struct {
	Prompt        string
	TrustTools    string
	TrustAllTools bool
	Agent         string
	Model         string
	V3            bool
	Cloud         bool
	Timeout       time.Duration
}

// jobControl is the in-memory handle for a live job.
type jobControl struct {
	cancel context.CancelFunc
	done   chan struct{}
}

// Manager owns the job directory: spawns kiro-cli, persists job.json + out.log,
// caps concurrency and collects finished artifacts.
type Manager struct {
	dir            string
	cli            string
	maxConcurrent  int
	maxOutputBytes int64
	ttl            time.Duration
	maxTotalBytes  int64

	mu    sync.Mutex
	jobs  map[string]*Job
	live  map[string]*jobControl
	sem   chan struct{}
	clock func() time.Time
}

// NewManager loads persisted jobs, marks any that were still queued/running
// when the previous process died as failed, and returns the manager.
func NewManager(dir, cli string, maxConcurrent int, maxOutputBytes int64, ttl time.Duration, maxTotalBytes int64) (*Manager, error) {
	if maxConcurrent < 1 {
		maxConcurrent = 1
	}
	if maxOutputBytes <= 0 {
		maxOutputBytes = 2 << 20
	}
	if ttl <= 0 {
		ttl = 24 * time.Hour
	}
	if maxTotalBytes <= 0 {
		maxTotalBytes = 64 << 20
	}
	m := &Manager{
		dir:            dir,
		cli:            cli,
		maxConcurrent:  maxConcurrent,
		maxOutputBytes: maxOutputBytes,
		ttl:            ttl,
		maxTotalBytes:  maxTotalBytes,
		jobs:           map[string]*Job{},
		live:           map[string]*jobControl{},
		sem:            make(chan struct{}, maxConcurrent),
		clock:          func() time.Time { return time.Now().UTC() },
	}
	if err := os.MkdirAll(filepath.Join(dir, "jobs"), 0o700); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(filepath.Join(dir, "work"), 0o700); err != nil {
		return nil, err
	}
	m.load()
	return m, nil
}

func (m *Manager) jobDir(id string) string  { return filepath.Join(m.dir, "jobs", id) }
func (m *Manager) jobFile(id string) string { return filepath.Join(m.jobDir(id), "job.json") }
func (m *Manager) logFile(id string) string { return filepath.Join(m.jobDir(id), "out.log") }

func (m *Manager) load() {
	entries, err := os.ReadDir(filepath.Join(m.dir, "jobs"))
	if err != nil {
		return
	}
	for _, e := range entries {
		if !e.IsDir() || !jobIDRe.MatchString(e.Name()) {
			continue
		}
		b, err := os.ReadFile(m.jobFile(e.Name()))
		if err != nil {
			continue
		}
		var j Job
		if err := json.Unmarshal(b, &j); err != nil || j.ID != e.Name() {
			continue
		}
		if !j.Terminal() {
			// The process that owned it is gone: the tmpfs record survived a restart.
			now := m.clock()
			j.Status = statusFailed
			j.Error = "interrupted by service restart"
			j.FinishedAt = &now
			if j.StartedAt != nil {
				j.DurationMS = now.Sub(*j.StartedAt).Milliseconds()
			}
		}
		m.jobs[j.ID] = &j
	}
}

func newJobID() (string, error) {
	var b [12]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(b[:]), nil
}

func promptPreview(p string) string {
	p = strings.TrimSpace(p)
	const max = 240
	if len(p) > max {
		return strings.ToValidUTF8(p[:max], "") + "…"
	}
	return p
}

// buildArgs is the kiro-cli command line: `chat --no-interactive [flags] <prompt>`.
func buildArgs(o runOptions) []string {
	args := []string{"chat", "--no-interactive"}
	if o.V3 {
		args = append(args, "--v3")
	}
	if o.Cloud {
		args = append(args, "--cloud")
	}
	if o.TrustAllTools {
		args = append(args, "--trust-all-tools")
	}
	if o.TrustTools != "" {
		args = append(args, "--trust-tools="+o.TrustTools)
	}
	if o.Agent != "" {
		args = append(args, "--agent", o.Agent)
	}
	if o.Model != "" {
		args = append(args, "--model", o.Model)
	}
	return append(args, o.Prompt)
}

// Start creates a job, persists it queued, and spawns its runner goroutine.
func (m *Manager) Start(o runOptions) (*Job, error) {
	id, err := newJobID()
	if err != nil {
		return nil, err
	}
	now := m.clock()
	timeout := o.Timeout
	if timeout <= 0 {
		timeout = 15 * time.Minute
	}
	sum := sha256.Sum256([]byte(o.Prompt))
	j := &Job{
		ID:             id,
		Status:         statusQueued,
		PromptPreview:  promptPreview(o.Prompt),
		PromptSHA256:   hex.EncodeToString(sum[:]),
		PromptBytes:    len(o.Prompt),
		Args:           buildArgs(o),
		TimeoutSeconds: int(timeout.Seconds()),
		CreatedAt:      now,
	}
	if err := os.MkdirAll(m.jobDir(id), 0o700); err != nil {
		return nil, err
	}
	m.mu.Lock()
	m.jobs[id] = j
	if err := m.persistLocked(j); err != nil {
		delete(m.jobs, id)
		m.mu.Unlock()
		return nil, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	ctl := &jobControl{cancel: cancel, done: make(chan struct{})}
	m.live[id] = ctl
	snap := j.snapshot()
	m.mu.Unlock()

	go m.run(ctx, ctl, j, o)
	return snap, nil
}

// limitWriter writes at most limit bytes to the job log and silently drops the
// rest, flagging truncation. It always reports a full write to keep the child's
// stdout/stderr happy when the cap is hit.
type limitWriter struct {
	mu        sync.Mutex
	f         *os.File
	n         int64
	limit     int64
	truncated bool
}

func (w *limitWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.n >= w.limit {
		w.truncated = true
		return len(p), nil
	}
	rem := w.limit - w.n
	chunk := p
	if int64(len(chunk)) > rem {
		chunk = chunk[:rem]
		w.truncated = true
	}
	n, err := w.f.Write(chunk)
	w.n += int64(n)
	if err != nil {
		return len(p), nil
	}
	return len(p), nil
}

func (w *limitWriter) state() (int64, bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.n, w.truncated
}

// run waits for a concurrency slot, spawns kiro-cli in its own process group,
// and records the outcome. Cancellation kills the whole group.
func (m *Manager) run(ctx context.Context, ctl *jobControl, j *Job, o runOptions) {
	defer close(ctl.done)
	defer ctl.cancel()

	select {
	case m.sem <- struct{}{}:
		defer func() { <-m.sem }()
	case <-ctx.Done():
		m.finish(j, ctx, nil, "", 0, false)
		return
	}

	workDir := filepath.Join(m.dir, "work", j.ID)
	if err := os.MkdirAll(workDir, 0o700); err != nil {
		m.finish(j, ctx, nil, "work dir: "+err.Error(), 0, false)
		return
	}
	logf, err := os.OpenFile(m.logFile(j.ID), os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		m.finish(j, ctx, nil, "log file: "+err.Error(), 0, false)
		return
	}
	w := &limitWriter{f: logf, limit: m.maxOutputBytes}

	cmd := exec.CommandContext(ctx, m.cli, j.Args...)
	cmd.Dir = workDir
	cmd.Env = os.Environ()
	cmd.Stdout = w
	cmd.Stderr = w
	cmd.Stdin = nil
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	// Kill the whole process group, not just kiro-cli: it spawns children.
	cmd.Cancel = func() error {
		if cmd.Process == nil {
			return nil
		}
		return syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
	}
	cmd.WaitDelay = 5 * time.Second

	m.mu.Lock()
	if !j.Terminal() && j.Status == statusQueued {
		now := m.clock()
		j.Status = statusRunning
		j.StartedAt = &now
		m.persistLocked(j)
	}
	m.mu.Unlock()

	err = cmd.Run()
	n, truncated := w.state()
	_ = logf.Close()
	code := 0
	var ee *exec.ExitError
	if err != nil {
		if errors.As(err, &ee) {
			code = ee.ExitCode()
		} else {
			code = 1
		}
	}
	m.finish(j, ctx, err, "", n, truncated, code)
}

// finish writes the terminal state once. It is safe to call from any goroutine.
func (m *Manager) finish(j *Job, ctx context.Context, runErr error, preErr string, outBytes int64, truncated bool, codes ...int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if j.Terminal() {
		return
	}
	now := m.clock()
	j.FinishedAt = &now
	j.OutputBytes = outBytes
	j.OutputTruncated = truncated
	if j.StartedAt != nil {
		j.DurationMS = now.Sub(*j.StartedAt).Milliseconds()
	}
	exit := 0
	if len(codes) > 0 {
		exit = codes[0]
	}
	switch {
	case preErr != "":
		j.Status = statusFailed
		j.Error = preErr
	case ctx.Err() == context.DeadlineExceeded:
		j.Status = statusFailed
		j.Error = fmt.Sprintf("timeout after %s", time.Duration(j.TimeoutSeconds)*time.Second)
	case ctx.Err() == context.Canceled:
		j.Status = statusCanceled
		j.Error = "canceled by caller"
	case runErr != nil:
		j.Status = statusFailed
		j.Error = runErr.Error()
	default:
		j.Status = statusDone
	}
	if j.Status == statusFailed || j.Status == statusDone {
		if len(codes) > 0 {
			j.ExitCode = &exit
		}
	}
	delete(m.live, j.ID)
	m.persistLocked(j)
}

func (m *Manager) persistLocked(j *Job) error {
	b, err := json.MarshalIndent(j, "", "  ")
	if err != nil {
		return err
	}
	tmp := m.jobFile(j.ID) + ".tmp"
	if err := os.WriteFile(tmp, append(b, '\n'), 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, m.jobFile(j.ID))
}

// snapshot returns a copy safe to serialize outside the lock.
func (j *Job) snapshot() *Job {
	c := *j
	if j.Args != nil {
		c.Args = append([]string(nil), j.Args...)
	}
	return &c
}

// Get returns a snapshot of the job, or nil when unknown.
func (m *Manager) Get(id string) *Job {
	if !jobIDRe.MatchString(id) {
		return nil
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	j := m.jobs[id]
	if j == nil {
		return nil
	}
	return j.snapshot()
}

// List returns up to limit jobs, newest first, optionally filtered by status.
func (m *Manager) List(limit int, status string) []*Job {
	m.mu.Lock()
	out := make([]*Job, 0, len(m.jobs))
	for _, j := range m.jobs {
		if status != "" && j.Status != status {
			continue
		}
		out = append(out, j.snapshot())
	}
	m.mu.Unlock()
	sort.Slice(out, func(a, b int) bool {
		if out[a].CreatedAt.Equal(out[b].CreatedAt) {
			return out[a].ID > out[b].ID
		}
		return out[a].CreatedAt.After(out[b].CreatedAt)
	})
	if limit > 0 && len(out) > limit {
		out = out[:limit]
	}
	return out
}

// Stats counts jobs by status for the health endpoint.
func (m *Manager) Stats() map[string]int {
	m.mu.Lock()
	defer m.mu.Unlock()
	s := map[string]int{"total": len(m.jobs)}
	for _, j := range m.jobs {
		s[j.Status]++
	}
	return s
}

// Wait blocks until the job is terminal or the wait elapses. It returns the
// latest snapshot.
func (m *Manager) Wait(id string, wait time.Duration) *Job {
	if !jobIDRe.MatchString(id) {
		return nil
	}
	m.mu.Lock()
	j := m.jobs[id]
	ctl := m.live[id]
	if j == nil {
		m.mu.Unlock()
		return nil
	}
	if j.Terminal() || ctl == nil || wait <= 0 {
		snap := j.snapshot()
		m.mu.Unlock()
		return snap
	}
	done := ctl.done
	m.mu.Unlock()

	if wait > 0 {
		t := time.NewTimer(wait)
		defer t.Stop()
		select {
		case <-done:
		case <-t.C:
		}
	}
	return m.Get(id)
}

// Cancel asks the job to stop; queued jobs are canceled without spawning.
func (m *Manager) Cancel(id string) *Job {
	if !jobIDRe.MatchString(id) {
		return nil
	}
	m.mu.Lock()
	j := m.jobs[id]
	ctl := m.live[id]
	m.mu.Unlock()
	if j == nil {
		return nil
	}
	if ctl != nil {
		ctl.cancel()
	}
	return m.Get(id)
}

// ReadOutput returns up to maxBytes of the job log from the start, and whether
// more remains.
func (m *Manager) ReadOutput(id string, maxBytes int64) (string, bool, error) {
	if !jobIDRe.MatchString(id) {
		return "", false, errBadID
	}
	f, err := os.Open(m.logFile(id))
	if err != nil {
		if os.IsNotExist(err) {
			return "", false, nil
		}
		return "", false, err
	}
	defer f.Close()
	if maxBytes <= 0 {
		maxBytes = 64 << 10
	}
	b, err := io.ReadAll(io.LimitReader(f, maxBytes+1))
	if err != nil {
		return "", false, err
	}
	if int64(len(b)) > maxBytes {
		return string(b[:maxBytes]), true, nil
	}
	return string(b), false, nil
}

var errBadID = errors.New("invalid job_id")

// GC removes expired jobs and, if the store still exceeds maxTotalBytes, the
// oldest finished jobs. It returns the number removed and bytes reclaimed.
func (m *Manager) GC() (int, int64) {
	m.mu.Lock()
	type cand struct {
		j   *Job
		dir string
	}
	now := m.clock()
	var all []cand
	var expired []cand
	for _, j := range m.jobs {
		if !j.Terminal() {
			continue
		}
		c := cand{j: j, dir: m.jobDir(j.ID)}
		all = append(all, c)
		if now.Sub(j.CreatedAt) > m.ttl {
			expired = append(expired, c)
		}
	}
	// Oldest first.
	sort.Slice(all, func(a, b int) bool { return all[a].j.CreatedAt.Before(all[b].j.CreatedAt) })
	m.mu.Unlock()

	var removed int
	var reclaimed int64
	remove := func(c cand) {
		size := dirSize(c.dir)
		if err := os.RemoveAll(c.dir); err == nil {
			m.mu.Lock()
			delete(m.jobs, c.j.ID)
			m.mu.Unlock()
			removed++
			reclaimed += size
		}
	}
	for _, c := range expired {
		remove(c)
	}
	total := dirSize(filepath.Join(m.dir, "jobs"))
	for _, c := range all {
		if total <= m.maxTotalBytes {
			break
		}
		if m.Get(c.j.ID) == nil {
			continue
		}
		size := dirSize(c.dir)
		remove(c)
		total -= size
	}
	return removed, reclaimed
}

func dirSize(dir string) int64 {
	var n int64
	_ = filepath.Walk(dir, func(_ string, info os.FileInfo, err error) error {
		if err == nil && !info.IsDir() {
			n += info.Size()
		}
		return nil
	})
	return n
}
