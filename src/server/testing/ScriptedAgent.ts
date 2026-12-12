import { Ids, Requests, type Run, type ThreadId, type ThreadState } from "@chat-primitives/core/protocol"
import type { ScriptedAgent as ContractAgent } from "@chat-primitives/core/protocol/testing"
import { Duration, Effect, HashMap, Option, Queue, Record, Ref, Schedule } from "effect"
import type { ScriptedSession } from "./ScriptedSdk.ts"
import type { ChatClient, ServerUnderTest } from "./ServerUnderTest.ts"

export type Agent = ContractAgent

type Preview = { readonly turnId: Ids.TurnId; readonly messageId: string }

const patiently = { schedule: Schedule.spaced(Duration.millis(10)), times: 500 }

const until = <A>(check: Effect.Effect<Option.Option<A>>) =>
  check.pipe(Effect.flatMap(Effect.fromOption), Effect.retry(patiently), Effect.orDie)

const openRequestIds = (state: ThreadState.ThreadState) =>
  Record.values(state.requests.entries).filter(Requests.isOpen).map((entry) => entry.request.id)

const signal = () => new AbortController().signal

const askTool = (session: ScriptedSession, call: { readonly name: string; readonly input: Record<string, unknown>; readonly toolUseID: string }) =>
  Effect.flatMap(Effect.fromNullishOr(session.options.canUseTool), (canUseTool) =>
    Effect.tryPromise(() => canUseTool(call.name, call.input, { signal: signal(), suggestions: [], toolUseID: call.toolUseID, requestId: `request-${call.toolUseID}` })))

const askSecret = (session: ScriptedSession, secret: { readonly label: string; readonly reason: string }) =>
  Effect.flatMap(Effect.fromNullishOr(session.options.onElicitation), (onElicitation) =>
    Effect.tryPromise(() =>
      onElicitation({
        serverName: "service",
        message: secret.reason,
        mode: "form",
        requestedSchema: { type: "object", properties: { [secret.label]: { type: "string", writeOnly: true } }, required: [secret.label] }
      }, { signal: signal(), requestId: `elicitation-${crypto.randomUUID()}` })))

const cannotAsk = (kind: string) => () => Effect.die(`the scripted agent cannot ask for ${kind}`)

const asked = (session: ScriptedSession, body: Requests.RequestBody) =>
  Requests.RequestBody.match(body, {
    Permission: (permission) =>
      askTool(session, {
        name: "mcp__router__call_tool",
        input: { tool: `${permission.tool.server}/${permission.tool.name}`, arguments: permission.input },
        toolUseID: permission.toolCallId
      }),
    Plan: (plan) => askTool(session, { name: "ExitPlanMode", input: { plan: plan.plan }, toolUseID: `plan-${crypto.randomUUID()}` }),
    Secret: (secret) => askSecret(session, secret),
    Question: cannotAsk("an answer to a question"),
    Form: cannotAsk("a form"),
    SignIn: cannotAsk("a sign-in"),
    RouteChange: cannotAsk("a route change")
  })

const assistantFrame = (reply: { readonly messageId: string; readonly text: string; readonly supersedes?: ReadonlyArray<string> }) => ({
  type: "assistant",
  parent_tool_use_id: null,
  session_id: "scripted-session",
  uuid: crypto.randomUUID(),
  ...(reply.supersedes === undefined ? {} : { supersedes: reply.supersedes }),
  message: { id: reply.messageId, role: "assistant", content: [{ type: "text", text: reply.text }] }
})

const success = { type: "result", subtype: "success", is_error: false, result: "done", total_cost_usd: 0.01, usage: { input_tokens: 10, output_tokens: 5 } }

export const make = Effect.fnUntraced(function*(input: { readonly server: ServerUnderTest["Service"]; readonly client: ChatClient }) {
  const scope = yield* Effect.scope
  const previews = yield* Ref.make(HashMap.empty<ThreadId.ThreadId, Preview>())

  const snapshot = (threadId: ThreadId.ThreadId) => Effect.orDie(input.client.snapshot({ threadId }))

  const openTurn = (threadId: ThreadId.ThreadId) => until(Effect.map(snapshot(threadId), (state) => Option.fromNullishOr(state.run.openTurn)))

  const sessionOf = (turn: typeof Run.OpenTurn.Type) =>
    until(Effect.flatMap(input.server.sdk, (sdk) => sdk.sessionFor(turn.answers)))

  const liveTurn = Effect.fnUntraced(function*(threadId: ThreadId.ThreadId) {
    const turn = yield* openTurn(threadId)

    return { turn, session: yield* sessionOf(turn) }
  })

  const previewFor = Effect.fnUntraced(function*(threadId: ThreadId.ThreadId, turnId: Ids.TurnId) {
    const known = yield* Ref.get(previews)
    const current = Option.filter(HashMap.get(known, threadId), (preview) => preview.turnId === turnId)

    return Option.getOrElse(Option.map(current, (preview) => preview.messageId), () => `msg_${crypto.randomUUID()}`)
  })

  const streamPreview = Effect.fnUntraced(function*(threadId: ThreadId.ThreadId, text: string) {
    const { turn, session } = yield* liveTurn(threadId)
    const messageId = yield* previewFor(threadId, turn.turnId)

    yield* Ref.update(previews, HashMap.set(threadId, { turnId: turn.turnId, messageId }))
    yield* Queue.offerAll(session.frames, [
      { type: "stream_event", parent_tool_use_id: null, event: { type: "message_start", message: { id: messageId } } },
      { type: "stream_event", parent_tool_use_id: null, event: { type: "content_block_delta", index: 0, delta: { type: "text_delta", text } } }
    ])
    yield* until(Effect.map(snapshot(threadId), (state) => Option.liftPredicate(state, (shown) => Record.has(shown.run.previews, Ids.MessageId.make(messageId)))))
  })

  const finishTurn = Effect.fnUntraced(function*(threadId: ThreadId.ThreadId) {
    const { turn, session } = yield* liveTurn(threadId)
    const messageId = yield* previewFor(threadId, turn.turnId)

    yield* Queue.offerAll(session.frames, [assistantFrame({ messageId, text: "Done." }), success])
    yield* until(Effect.map(snapshot(threadId), (state) => Option.liftPredicate(state, (shown) => shown.run.openTurn?.turnId !== turn.turnId)))
  })

  const openRequest = Effect.fnUntraced(function*(threadId: ThreadId.ThreadId, body: Requests.RequestBody) {
    const { session } = yield* liveTurn(threadId)
    const before = openRequestIds(yield* snapshot(threadId))

    yield* Effect.forkIn(Effect.orDie(asked(session, body)), scope)
    yield* until(Effect.map(snapshot(threadId), (state) => Option.liftPredicate(state, (shown) => openRequestIds(shown).length > before.length)))
  })

  const supersede = Effect.fnUntraced(function*(threadId: ThreadId.ThreadId, messageIds: ReadonlyArray<Ids.MessageId>) {
    const { turn, session } = yield* liveTurn(threadId)
    const messageId = yield* previewFor(threadId, turn.turnId)
    const head = (yield* snapshot(threadId)).cursor ?? 0

    yield* Queue.offer(session.frames, assistantFrame({ messageId, text: "Instead.", supersedes: messageIds }))
    yield* until(Effect.map(snapshot(threadId), (state) => Option.liftPredicate(state, (shown) => (shown.cursor ?? 0) > head)))
  })

  const agent: ContractAgent = { streamPreview, finishTurn, openRequest, supersede }

  return agent
})
