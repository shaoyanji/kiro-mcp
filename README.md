# kiro-mcp

Async, bearer-authenticated MCP gateway in front of [Kiro CLI](https://kiro.dev/docs/cli/).
One Go binary, no dependencies beyond the `kiro-cli` on `PATH`.

Every run is a job: `kiro_run` spawns `kiro-cli chat --no-interactive --output-format
stream-json "<prompt>"` in the background and returns a `job_id` immediately, so MCP clients
never hold a request open for minutes. When the turn finishes the job carries the Kiro
`session_id`, and `kiro_resume` (or `kiro_run` with `resume_id`) continues that session for
the next turn — local sessions and Kiro cloud repo sessions alike. `kiro_result` long-polls up
to `wait_seconds` for the final answer text, `kiro_status` / `kiro_list` inspect jobs,
`kiro_cancel` kills the `kiro-cli` process group.

## Endpoints

| Route | Method | Auth | Purpose |
| --- | --- | --- | --- |
| `/` | POST | token | MCP JSON-RPC 2.0 (Streamable HTTP, stateless): `initialize`, `ping`, `tools/list`, `tools/call`, `notifications/*` → 202 |
| `/healthz` (and `GET /`) | GET | token | health: status, version, kiro-cli presence, job counters, GC policy |

The token is accepted three ways (same as fleet-mcp): `Authorization: Bearer $KIRO_MCP_TOKEN`,
`X-Kiro-Token: $KIRO_MCP_TOKEN`, or `?token=$KIRO_MCP_TOKEN`. Missing/wrong tokens get `401`
with `WWW-Authenticate: Bearer`. The process refuses to start when `KIRO_MCP_TOKEN` is empty.

## Tools

| Tool | Arguments | Returns |
| --- | --- | --- |
| `kiro_run` | `prompt` (required), `repo`, `resume_id`, `trust_tools`, `trust_all_tools`, `agent`, `model`, `v3`, `cloud`, `timeout_seconds` (10-3600, default 900), `wait_seconds` (0-120, default 0) | job object (`job_id`, `status`, `session_id`, `engine`, timings, `output`/`pending` when waited) |
| `kiro_resume` | `session_id` (required), `prompt` (required), `wait_seconds` (0-120, default 0), `timeout_seconds` (10-3600, default 900), `trust_tools`, `trust_all_tools` | job object for the next turn on that session (`session_id` stays the same) |
| `kiro_status` | `job_id` | job object incl. `session_id`, `engine`, `repo`, `stop_reason` |
| `kiro_result` | `job_id`, `wait_seconds` (0-120, default 30), `max_bytes` (1024-1048576, default 65536) | job object + `output` (final answer text), `output_more` (or `pending: true`) |
| `kiro_cancel` | `job_id` | job object (kills the whole `kiro-cli` process group) |
| `kiro_list` | `limit` (1-100, default 20), `status` | `{count, jobs[]}` newest first |

Job `status` is `queued` → `running` → `done` | `failed` | `canceled`. A failed job carries
`error` and `exit_code`. `output` is the human-facing answer: the `runFinished.finalText`
from the stream-json events (or the streamed `agent_message_chunk` text, or the raw log when
the output was plain text).

### Sessions: multi-turn and cloud repo sessions

- `kiro_run` with `repo: "owner/name"` opens a **Kiro cloud repo session** (`--cloud --repo`).
  The returned job carries `session_id`; pass it to `kiro_resume` for further turns. The
  session keeps its cloned repo and its engine across turns.
- `kiro_resume` sends `--resume-id <session_id>` and no engine flag, so kiro-cli resumes the
  session with the engine it was created with (v2 local session, V3 cloud session).
- `kiro_run` with `resume_id` is the same thing as `kiro_resume`.

### Engine under API-key auth

The v3 engine rejects API-key credentials, so under `KIRO_API_KEY` auth:

- `v3` defaults to `false` and plain runs pass `--v2` (the engine is pinned to v2).
- `v3: true` is **refused** with a structured error `v3_rejected_with_api_key` instead of
  being silently downgraded.
- `repo` / `cloud` sessions run on Kiro's V3 cloud engine automatically (kiro-cli rejects
  `--v2` together with `--cloud`), and resumed sessions keep the engine they were made with.

kiro-cli is invoked as:

```
kiro-cli chat --no-interactive --output-format stream-json [--cloud [--repo owner/name]] [--resume-id ID] [--v2|--v3] [--trust-all-tools] [--trust-tools=read,grep_search] [--agent NAME] [--model NAME] "<prompt>"
```

Each job runs in its own empty directory under `$STATE_DIR/work/<job_id>` (not the service's
cwd), in its own process group, with a hard wall-clock timeout.

## Environment

| Var | Default | Meaning |
| --- | --- | --- |
| `PORT` | `8092` | listen port (all interfaces) |
| `STATE_DIR` | `/dev/shm/kiro-mcp` | job store: `jobs/<id>/{job.json,out.log}` + `work/<id>` |
| `KIRO_MCP_TOKEN` | — (required) | bearer token clients must send |
| `KIRO_API_KEY` | — | passed through to `kiro-cli`; run `kiro-cli logout` on the host so a cached interactive login cannot override it |
| `KIRO_CLI` | `kiro-cli` | binary name or path |
| `MAX_CONCURRENT` | `2` | job concurrency cap (extra jobs stay `queued`) |
| `JOB_TIMEOUT` | `15m` | default wall-clock limit per job |
| `JOB_MAX_OUTPUT_BYTES` | `2097152` | per-job output cap; further bytes are dropped and `output_truncated` is set |
| `JOB_TTL` | `24h` | finished jobs older than this are swept |
| `JOB_MAX_BYTES` | `67108864` | total job-store cap on tmpfs (oldest finished jobs evicted) |
| `GC_INTERVAL` | `15m` | sweep interval (also runs at start) |
| `PUBLIC_URL` | `https://mcp-kiro.bountystash.com` | reported by `/healthz` |

The prompt is not persisted: `job.json` keeps a bounded `prompt_preview`, `prompt_bytes`,
`prompt_sha256` and the flag list (`args` never contains the prompt). Jobs left
`queued`/`running` by a crash are marked `failed` ("interrupted by service restart") on the
next start.

## Build and release

Tag `v*` triggers `.github/workflows/release.yml`: `go vet ./...`, `go test ./...`, then a
static `linux/amd64` build (`CGO_ENABLED=0`) published as the release asset
`kiro-mcp-linux-amd64`. Local: `CGO_ENABLED=0 go build -o kiro-mcp-linux-amd64 .`

## Deployment

Deployed on lumi (`devji@100.110.93.14`) as user systemd `kiro-mcp.service` on
`127.0.0.1:8092`, exposed as `https://mcp-kiro.bountystash.com/` through the lumi
cloudflared tunnel, and registered in the `mcp.bountystash.com` hub manifest. The
idempotent deploy task lives in `shaoyanji/nixconfig` (`taskfiles/kiro-mcp.yml`):
`task kiro-mcp:deploy`, `task kiro-mcp:smoke`, `task kiro-mcp:status`,
`task kiro-mcp:teardown`.
