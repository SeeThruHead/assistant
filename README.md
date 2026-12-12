# sth-pocket assistant

Shane's always-on personal assistant: a long-running Effect v4 service around the Claude Agent SDK
(`claude-opus-5-5`). It answers turns in conversations and streams back answer parts (text deltas, tool-call
start and finish, views). sth-pocket on the phone is its face; the adapter to the pocket server comes later.

## Run it

```sh
bun install
bun run ask "what's my budget left for eating out this month?"   # one turn, parts printed as they arrive
bun run ask --conversation trip "and hotels near the Pantheon?"   # pick a conversation (default: cli)
bun run start                                                    # the long-running service: schedules, resume
bun run test                                                     # vitest under Bun, SDK faked at query()
bun run typecheck
```

State lives in `~/.local/share/sth-pocket/assistant/` (override with `STH_POCKET_ASSISTANT_HOME`):
`assistant.sqlite` (the conversation event log) and `work/` (code mode's sandboxed working folder). The model
can be changed with `STH_POCKET_ASSISTANT_MODEL`, the router with `STH_MCP_ROUTER_URL`.

## How it fits together

- `Assistant.ask({ conversation, turn }) => Stream<AnswerPart>` is the core. Each conversation gets one fiber
  with an inbox, so its turns run one at a time in order; different conversations run side by side.
- Every turn is written to SQLite as events (`TurnAsked`, `SessionStarted`, `PartAnswered`, `TurnEnded`); a
  turn's state is a fold over its events, never a stored status. A turn id is its idempotency key: asking an
  answered turn again replays it from the log, and a failed or unfinished one runs again.
- A conversation keeps its Claude session id (from the SDK's `init` message) and every later turn passes
  `resume`, so a restart continues every conversation where it was. `bun run start` also re-runs turns a
  crash left unfinished (`Assistant.resumeUnfinished`).
- Tools: the whole sth-mcp router as one Streamable HTTP MCP server (MuninnDB memory is its `muninn` server,
  vault `home`); code mode with the SDK's Bash, Read, Write, Edit, Glob and Grep inside a bubblewrap sandbox
  in `work/`; and `show_view`, an in-process MCP tool whose input is the view tree in `src/view/View.ts`.
  `show_view` calls become `ViewShown` parts. `View.ts` is the one module to swap for `packages/protocol`.
- Settings, CLAUDE.md files and hooks on the machine are not loaded (`settingSources: []`), only the MCP
  servers given here (`strictMcpConfig`), and anything not on the allow list is refused (`dontAsk`).
- `Schedules` runs proactive jobs on Effect `Schedule.cron`; the example is a morning brief at 07:30
  America/Toronto, answered as a view in the `morning-brief` conversation and published on
  `Schedules.messages` as a `MessageToShane`.
- The seam for the pocket server: an `AgentRpcs` adapter calls `Assistant.ask` for each turn from the phone
  and forwards the parts, and subscribes to `Schedules.messages` to push them. Until it exists, `main.ts`
  only logs those messages (a message published with no subscriber is not kept; the adapter's outbox will
  own delivery).

## Secrets

The router's bearer token is read at start with `sth-bao get shared/mcp-router/password value`, kept as a
`Redacted` value in memory, and handed to the SDK's Claude Code process over stdin
(`mcpServersDelivery: "initialize"`), so it is never on a command line, in an environment variable, a log
or the repo.

## Auth

Development used **the local Claude Code login** on STHDEV (the OAuth credentials in
`~/.claude/.credentials.json`; `ANTHROPIC_API_KEY` was not set). The SDK picks that up on its own.

An always-on deployment needs:

- An Anthropic API key in `ANTHROPIC_API_KEY` for the service (stored in OpenBao and passed through the
  service unit's environment). A Claude subscription login is meant for personal interactive use; check
  current terms before running an always-on agent on it.
- An OpenBao identity on the host so `sth-bao` can read `shared/mcp-router/password` at start.
- `bwrap` (bubblewrap) installed, or code mode refuses to start its sandbox.
- A supervisor (a systemd user unit running `bun run start`) and a backup of `assistant.sqlite`. The SDK's
  own session transcripts under `~/.claude/projects/` are what `resume` reads, so they need to survive too.
