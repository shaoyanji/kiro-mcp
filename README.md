# kiro-mcp

Async, bearer-authenticated MCP gateway in front of [Kiro CLI](https://kiro.dev/docs/cli/).
One Go binary, no dependencies beyond the `kiro-cli` on `PATH`.

Every run is a job: `kiro_run` spawns `kiro-cli chat --no-interactive "<prompt>"` in the
background and returns a `job_id` immediately, so MCP clients never hold a request open
for minutes. `kiro_result` long-polls up to `wait_seconds` for the final output,
`kiro_status` / `kiro_list` inspect jobs, `kiro_cancel` kills the `kiro-cli` process group.

## Endpoints

| Route | Method | Auth | Purpose |
| --- | --- | --- | --- |
| `/` | POST | Bearer | MCP JSON-RPC 2.0 (Streamable HTTP, stateless): `initialize`, `ping`, `tools/list`, `tools/call`, `notifications/*` → 202 |
| `/healthz` (and `GET /`) | GET | Bearer | health: status, version, kiro-cli presence, job counters, GC policy |

Every route requires `Authorization: Bearer $KIRO_MCP_TOKEN`; missing/wrong tokens get
`401` with `WWW-Authenticate: Bearer`. The process refuses to start when
`KIRO_MCP_TOKEN` is empty.

## Tools

| Tool | Arguments | Returns |
| --- | --- | --- |
| `kiro_run` | `prompt` (required), `trust_tools`, `trust_all_tools`, `agent`, `model`, `v3`, `cloud`, `timeout_seconds` (10-3600, default 900), `wait_seconds` (0-120, default 0) | job object (`job_id`, `status`, timings, `output`/`pending` when waited) |
| `kiro_status` | `job_id` | job object |
| `kiro_result` | `job_id`, `wait_seconds` (0-120, default 30), `max_bytes` (1024-1048576, default 65536) | job object + `output`, `output_more` (or `pending: true`) |
| `kiro_cancel` | `job_id` | job object (kills the whole `kiro-cli` process group) |
| `kiro_list` | `limit` (1-100, default 20), `status` | `{count, jobs[]}` newest first |

Job `status` is `queued` → `running` → `done` | `failed` | `canceled`. A failed job carries
`error` and `exit_code`; `output` holds stdout+stderr.

kiro-cli is invoked as:

```
kiro-cli chat --no-interactive [--v3] [--cloud] [--trust-all-tools] [--trust-tools=read,grep_search] [--agent NAME] [--model NAME] "<prompt>"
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

The prompt is not persisted: `job.json` keeps a bounded `prompt_preview`, `prompt_bytes`
and `prompt_sha256`. Jobs left `queued`/`running` by a crash are marked `failed`
("interrupted by service restart") on the next start.

## Build and release

Tag `v*` triggers `.github/workflows/release.yml`: `go vet ./...`, `go test ./...`, then a
static `linux/amd64` build (`CGO_ENABLED=0`) published as the release asset
`kiro-mcp-linux-amd64`. Local: `CGO_ENABLED=0 go build -o kiro-mcp-linux-amd64 .`

## Deployment

Deployed on lumi (`devji@100.110.93.14`) as user systemd `kiro-mcp.service` on
`127.0.0.1:8092`, exposed as `https://mcp-kiro.bountystash.com/` through the lumi
cloudflared tunnel, and registered in the `mcp.bountystash.com` hub manifest. The
idempotent deploy task lives in `shaoyanji/nixconfig` (`taskfiles/kiro-mcp.yml`):
`task kiro-mcp:deploy`, `task kiro-mcp:status`, `task kiro-mcp:teardown`.
