# pi-msg

Drive the [Pi](https://pi.dev) coding agent entirely over XMPP.

`pi-msg` launches `pi --mode rpc`, then bridges Pi's JSONL event stream to XMPP, with command interception for system commands like `/new`.

RPC stdout records support up to 64 MiB, including image-heavy aggregate events.
Read/framing failures terminate the broken transport instead of silently leaving
Pi blocked; see [RPC transport limits and lifecycle](docs/rpc.md).


## Comms

```mermaid
sequenceDiagram
    participant You as You (XMPP client)
    participant Bridge as pi-msg
    participant Pi as pi --mode rpc
    You->>Bridge: "fix the build"
    Bridge->>Pi: prompt
    Pi-->>Bridge: send_message tool call
    Bridge-->>You: explicit XMPP message
    Note over Pi,Bridge: final assistant text stays internal
    You->>Bridge: "/new"
    Bridge->>Pi: {type:"new_session"}
    Note over Pi: fresh session
```

## Supported features

- Sessions resuming across restarts, `/new` to reset
- `/next` (or standalone `&`) to reset immediately and reconcile the old session in the background
- Pi slash commands work over chat
- XMPP DMs and group chats
- Explicit outbound messages via `send_message`, with optional XMPP thread IDs; final assistant text is internal
- Threaded replies via `reply_to`
- Room and 1:1 history via `read_messages`
- MAM supported
- File transfer (XEP-0363/0066)
- Reactions (XEP-0444)
- Presence updates, including active background subagents
- Last Activity (XEP-0012) online-resource idle-time responses ([privacy and usage](docs/last-activity.md))
- Read receipts

## Background work and presence

With `pi-subagents` loaded, session-owned background children keep the account
busy after the parent turn ends: XMPP shows **dnd**, `1 subagent`
(or a plural count). Concurrent children aggregate; future chain stages do not.
Parent thinking/tool/retry labels take priority while a parent turn is active.
Background processes show as `1 shell` / `2 shells`, or alongside subagents as
`2 subagents; 2 shells`. Once all work finishes,
normal listening/away behavior returns. Only counts are published, never tasks,
prompts, or child output. See [Subagent presence integration](docs/subagents.md#presence-integration)
for lifecycle, cleanup, and compatibility details.

With `pi-processes`, periodic process heartbeats default to ten minutes. An
opt-in adapter adds `heartbeatSeconds` to `process start` (including `0` to
disable periodic reports for that process without disabling exit/log notices).
See [Process heartbeats](docs/process-heartbeats.md) for loading and compatibility.

## Commands

Your chat messages → routed to Pi:

| You send | Becomes |
| --- | --- |
| plain text | a prompt to the agent |
| `/skill:name …`, `/template …`, any extension command | a prompt (Pi expands/runs it) |
| `/new` | `new_session` (fresh session; connection stays up) |
| `/next` or standalone `&` | fresh session immediately; independent background issue/wiki reconciliation of the previous session (requires `reconcileSkill`; refuses active/queued/session-owned background work) |
| `/compact [instructions]` | `compact` |
| `/model <provider/id>` or `/model <search>` | `set_model` |
| `/models` | list available models with the current one marked (no LLM turn) |
| `/session` | session stats — id, file, message counts, tokens, cost (no LLM turn) |
| `/name [name]` | show the session display name, or set it |
| `/think <off\|low\|medium\|high\|…>` | `set_thinking_level` |
| `/abort` (or `/stop`) | `clear_queue`, then `abort` — stops the run AND flushes pi's queued messages: a steer that landed mid-run can't start a fresh run the instant the aborted one stops. The reply names how many queued messages it dropped. |
| `!` | `abort` only — the quick interrupt. Stops whatever is currently running (a command or thinking) but leaves queued messages intact, so the next one is evaluated right after. |
| `/dump` (or `/dump pretty`) | send the session transcript to the owner — raw JSONL, or `pretty` for indented per-record JSON (no LLM turn) |
| `/export` | render the current session to HTML via pi's `export_html` RPC and **send it as a file over XMPP** (XEP-0363 HTTP Upload) — **deterministic**, no agent turn; the rendered session lands as an inline, downloadable file |
| `/quit` (or `/exit`) | shut down the bridge and Pi |

`!` can also be used as command prefix — `/new` and `!new` are
interchangeable, including `/next` and `!next`. Only exact standalone `&` is
an alias; other ampersand text is a normal prompt. `/next` takes no arguments.
The bridge sends queued/start and final notices to the initiating conversation;
no old context is injected into the fresh session. See [Background reconciliation](docs/next.md)
for private artifacts, timeout/cancellation, restart recovery, and shared-wiki
concurrency limitations.

## Configuration

Create `~/.config/pi-msg/config.json` (override the path with `PI_MSG_CONFIG`), then
`chmod 600` it:

```json
{
  "accounts": {
    "default": {
      "jid": "pi@chat.example.com",
      "password": "super-secret",
      "owner": "you@chat.example.com",
      "model": "anthropic/claude-sonnet-latest",
      "workdir": "/path/to/your/project"
    }
  }
}
```

Per-account fields:

| field | required | default | notes |
| --- | --- | --- | --- |
| `jid` | yes | — | bare JID of the bot account |
| `password` | yes | — | bot account password |
| `owner` | yes | — | the human this account relays to; the **canonical** (trusted) driver |
| `service` | no | `<jid-domain>:5222` | `host:port` (a leading `xmpp://` is tolerated) |
| `resource` | no | `pi-msg` | XMPP resource (client-session label) |
| `model` | no | Pi's default | model pattern passed to `pi --model` |
| `workdir` | no | current dir | working directory for the agent (also where Pi discovers `AGENTS.md`/`CLAUDE.md`) |
| `reconcileSkill` | no | disabled | absolute path to the unattended reconciliation `SKILL.md`, e.g. `/home/beltino/beltino/.pi/skills/reconcile/SKILL.md`; enables `/next` / `&`. Read/copied before reset; sibling learn skill loaded when present. See [operations](docs/next.md). |
| `rooms` | no | `[]` | group-chat rooms: objects with `jid`, `trigger`, and `reactions`; legacy `room`, `errorRoom`, and `role: "error"` are rejected |
| `nick` | no | JID localpart | occupant nickname used in the room(s) |
| `roomTrigger` | no | `nick` | account-wide address prefix that makes a room message a prompt (e.g. `pi` → `pi: …`); override per room |
| `untaggedOwnerToFree` | no | `false` | Also deliver unaddressed owner room traffic to free agents; by default only recent room participants receive it. Explicit [presence tags](docs/routing.md#room-addressing-and-delivery) and `@all` are unaffected. |
| `uploadService` | no | auto-probed | XEP-0363 upload component JID for file transfer (e.g. `upload.chat.example.com`) |
| `pingInterval` | no | `60s` | keepalive cadence (Go duration): XEP-0199 server ping + XEP-0410 MUC self-ping; `0` disables |
| `reactions` | no | `false` | XEP-0444 reactions and lifecycle acknowledgements; override per room |
| `allowArbitraryJid` | no | `false` | Allow `send_message` and `read_messages` to target valid peer JIDs outside the owner/configured-room default allowlist; configured rooms must still be configured |
| `awayTimeout` | no | `20m` | Positive Go duration (e.g. `"5m"`) before idle presence becomes away; `0`, negative and malformed values are rejected. Does not change the standard 20m room-participation window or enable automatic cleanup. |
| `autoreconcileTimeout` | no | disabled | Experimental Go duration (e.g. `"30m"`); absent/`"0"` is inert. Idle optional reconcile → self receipt → bounded recap → exact native fresh session → XA. Cannot combine with `resetSessionOnAway`. See [operations](docs/autoreconcile.md). |
| `autoreconcileHistoryMessages` | no | `10` | Recent eligible sent/admitted messages globally, `0..100`; counts alone never enable automatic cleanup. |
| `autoreconcileOwnerHistoryMessages` | no | `10` | Independent owner-authored history floor, `0..100`; retained separately from peer traffic. Both counts zero omit chat bodies, not startup guidance. |
| `resetSessionOnAway` | no | `false` | Start a fresh Pi session when the account becomes idle/away; prior session files are retained |
| `beforeAgentStartText` | no | — | literal text added to the system prompt before every turn; empty or whitespace means unset |
| `avatar` | no | — | path to a local image (PNG/JPEG/GIF) published as the bot's XEP-0153 vCard profile picture on connect |
| `creditWatch` | no | — | low-credit protection with a `minBelowUsd` floor. Reports the remaining OpenRouter balance after every `/new`, and a proactive watcher probes the balance hourly and DMs the owner when it drops below the floor (re-warns at most every 6h while still below). e.g. `{ "creditWatch": { "minBelowUsd": 2 } }`. Only active when pi's auth file (`<config-dir>/auth.json`) holds an `openrouter` api key; otherwise it's skipped |
| `mam` | no | `true` | MAM support; set `false` to disable archive backfill |
| `lastActivity` | no | `true` | XEP-0012 online-resource idle-time responses; set `false` to reply with `service-unavailable` instead |

Multiple accounts: add more keys under `accounts`; `default` is used only when
`PI_MSG_ACCOUNT` is unset or empty. An explicit unknown name is an error; it never
falls back to `default`. For an intentional alternate name, add a top-level
`"accountAliases": {"leader": "default"}` mapping. Aliases must point directly to
existing accounts and cannot shadow account names or chain through other aliases.
They retain the target account's canonical name for session/inbox state.

For independent app calls, see [Stateless XMPP requests](docs/request.md): `mode: "request"` runs a fresh tool-free Pi for each allowed DM and replies with a schema-validated JSON file. It never opens a chat session.

In ordinary 1:1 chat mode only the `owner` JID may drive the agent. Outbound chat is sent only by `send_message`; see [Messaging and Room Addressing](docs/routing.md).

Provider failures (usage limits, exhausted credits, authentication errors, etc.)
are reported directly to the owner as `⚠️ Model run failed: …`, without requiring
`creditWatch`. Alerts wait until Pi's automatic retries/continuations settle, so
recovered transient errors stay silent. A failed run does not trigger a no-reply
recovery prompt against the same failing provider.

## Project layout

- `cmd/pi-msg/` — executable entry point
- `internal/pimsg/` — bridge implementation and tests
- `internal/pimsg/piext/` — embedded Pi extension source
- `docs/`, `scripts/` — project documentation and tooling

## Building

```bash
make build
```

This is packaged for Nix.

```bash
nix run   github:zachpmanson/pi-msg    # run the bridge
nix build github:zachpmanson/pi-msg    # build the package (bin: pi-msg)
```

Dev shell (Go + gopls + Node.js for companion tests) via `nix develop`, or automatically with
[direnv](https://direnv.net/) — the repo ships a `.envrc` (`use flake`); run
`direnv allow` once.

### On-demand spawns: `--prompt`

`pi-msg --prompt "<task>"` (alias `--command`) spawns a **fresh, on-demand
persona**. It intentionally does **not** resume the saved session
(stateless by construction) or pick up any missed messages.

The same payload can ride the existing one-shot start-directive file
(`<config-dir>/<account>.start`, written via `writePromptDirective`):

```
prompt
resolve zachpmanson/pi-msg#35 and open a PR
```

Either way the directive file is consumed (one-shot); an explicit `--prompt`
flag overrides a file-delivered payload. Routine restarts that carry no prompt
keep the existing resume + proactive/idle behavior unchanged.
