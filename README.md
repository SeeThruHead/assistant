# assistant

Shane's always-on personal assistant: a long-running Effect v4 service around the Claude Agent SDK
(`claude-opus-5-5`). It answers turns in conversations and streams back answer parts (text deltas, tool-call
start and finish, views). sth-pocket on the phone is its face, reached through the pocket server
(sth-pocket's `apps/server`) as the agent `assistant`. The protocol comes from `@sth-pocket/protocol` on the
Gitea npm registry (`.npmrc`).

## Run it

```sh
bun install
bun run ask "what's my budget left for eating out this month?"   # one turn, parts printed as they arrive
bun run ask --conversation trip "and hotels near the Pantheon?"   # pick a conversation (default: cli)
bun run start                                                    # the service: pocket link, schedules, resume
bun run test                                                     # vitest under Bun, SDK faked at query()
bun run typecheck
```

State lives in `~/.local/share/sth-pocket/assistant/` (override with `STH_POCKET_ASSISTANT_HOME`):
`assistant.sqlite` (the conversation event log) and `work/` (code mode's sandboxed working folder). The model
can be changed with `STH_POCKET_ASSISTANT_MODEL`, the router with `STH_MCP_ROUTER_URL`.

`bun run start` connects to the pocket server at `POCKET_URL` (default `ws://127.0.0.1:8795`) as
`POCKET_AGENT_ID` (default `assistant`), with the agent token read from `POCKET_AGENT_TOKEN_FILE` (default
`~/.config/sth-pocket/assistant-token`, mode 600). Mint it on the server with
`bun run token:new agent assistant` and write the printed token to that file.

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
  in `work/`; and `show_view`, an in-process MCP tool whose input is the protocol's view tree
  (`ViewTree.View` from `@sth-pocket/protocol`). `show_view` calls become `ViewShown` parts.
- Settings, CLAUDE.md files and hooks on the machine are not loaded (`settingSources: []`), only the MCP
  servers given here (`strictMcpConfig`), and anything not on the allow list is refused (`dontAsk`).
- `Schedules` runs proactive jobs on Effect `Schedule.cron`; the example is a morning brief at 07:30
  America/Toronto, answered as a view in the `morning-brief` conversation and published on
  `Schedules.messages` as a `MessageToShane`.
- `PocketLink` is the `AgentRpcs` adapter. It holds a `Connect` stream open (reconnecting every 5 seconds
  when it drops), answers each turn delivery with `Assistant.ask`, streams the parts back as answer chunks and
  acknowledges the delivery only after the answer ends, so an unfinished one is delivered again. A reply to
  a view, or an approve or deny on a tool call, is asked as a new turn and answered with a new message in
  the thread it came from; a topic thread's turns run in that thread's own Claude session (keyed by the
  thread id), so threads do not share context with the main conversation. Message ids, view ids and chunk keys are
  derived from the turn id, so resending after a crash is applied once by the server.
- `Schedules.messages` go to the server through `OpenMessage` with a push; the morning brief's key is its
  job and day, so it is sent once even if the send is retried.

## Secrets

The router's bearer token is read at start with `sth-bao get shared/mcp-router/password value`, kept as a
`Redacted` value in memory, and handed to the SDK's Claude Code process over stdin
(`mcpServersDelivery: "initialize"`), so it is never on a command line, in an environment variable, a log
or the repo.

## Auth and always-on

The always-on assistant on STHDEV runs on **this machine's Claude Code login** (the OAuth credentials in
`~/.claude/.credentials.json`; `ANTHROPIC_API_KEY` is not set). The SDK picks that up on its own, so the
service has to run as the user who is logged in to Claude Code, and it stops answering if that login
expires or is logged out. Switching to an API key later means setting `ANTHROPIC_API_KEY` in the unit's
environment (from OpenBao), nothing else.

It runs as the systemd user unit `assistant.service` beside sth-pocket's `sth-pocket-server.service`
(`deploy/systemd/`), installed by `scripts/install-services.sh`: restart on failure, logs in the journal
(`journalctl --user -u assistant -f`), state under `~/.local/share/sth-pocket/assistant/`. The install
script needs the agent token in `~/.config/sth-pocket/assistant-token` and stops if it is missing; mint it
on the pocket server. The unit points at the checkout the script was run from; rerun it from
`~/code/assistant` after a merge.

It also needs:

- An OpenBao identity on the host so `sth-bao` can read `shared/mcp-router/password` at start.
- `bwrap` (bubblewrap) installed, or code mode refuses to start its sandbox.
- A supervisor (a systemd user unit running `bun run start`) and a backup of `assistant.sqlite`. The SDK's
  own session transcripts under `~/.claude/projects/` are what `resume` reads, so they need to survive too.
