package main

import (
	"bufio"
	"encoding/json"
	"strings"
)

// streamInfo is what kiro-cli's `--output-format stream-json` events tell us:
// the Kiro session id (the key to chaining follow-up turns), the engine that
// actually ran, and the final answer text.
type streamInfo struct {
	SessionID  string
	Engine     string
	StopReason string
	FinalText  string
	HasFinal   bool
	RunStatus  string
	RunError   string
	ChunkText  string
	Events     int
}

// parseStream reads JSON Lines from kiro-cli. Non-JSON lines (text mode, stray
// stderr) are ignored; Output() falls back to the raw log when no event parsed.
func parseStream(raw string) streamInfo {
	var si streamInfo
	var chunks strings.Builder
	sc := bufio.NewScanner(strings.NewReader(raw))
	sc.Buffer(make([]byte, 0, 64<<10), 8<<20)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if len(line) == 0 || line[0] != '{' {
			continue
		}
		var ev struct {
			Type string          `json:"type"`
			Data json.RawMessage `json:"data"`
		}
		if err := json.Unmarshal([]byte(line), &ev); err != nil || ev.Type == "" {
			continue
		}
		si.Events++
		var data struct {
			SessionID  string `json:"sessionId"`
			Engine     string `json:"engine"`
			Status     string `json:"status"`
			StopReason string `json:"stopReason"`
			FinalText  string `json:"finalText"`
			Message    string `json:"message"`
			Update     struct {
				SessionUpdate string `json:"sessionUpdate"`
				Content       struct {
					Type string `json:"type"`
					Text string `json:"text"`
				} `json:"content"`
			} `json:"update"`
		}
		if len(ev.Data) > 0 {
			_ = json.Unmarshal(ev.Data, &data)
		}
		if data.SessionID != "" && si.SessionID == "" {
			si.SessionID = data.SessionID
		}
		switch ev.Type {
		case "runStarted":
			if data.Engine != "" {
				si.Engine = data.Engine
			}
		case "runFinished":
			si.HasFinal = true
			si.FinalText = data.FinalText
			si.StopReason = data.StopReason
			si.RunStatus = data.Status
			if data.SessionID != "" {
				si.SessionID = data.SessionID
			}
		case "runError":
			si.RunError = data.Message
		case "sessionUpdate":
			if data.Update.SessionUpdate == "agent_message_chunk" && data.Update.Content.Text != "" {
				chunks.WriteString(data.Update.Content.Text)
			}
		}
	}
	si.ChunkText = chunks.String()
	return si
}

// Output is the human-facing answer: runFinished.finalText when present, else
// the streamed agent chunks, else the raw log (plain-text fallback).
func (si streamInfo) Output(raw string) string {
	if si.HasFinal {
		return si.FinalText
	}
	if si.ChunkText != "" {
		return si.ChunkText
	}
	return raw
}
