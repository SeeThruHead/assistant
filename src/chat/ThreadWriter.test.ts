import { assert, describe, it } from "@effect/vitest"
import { Array, Context, Deferred, Effect, Fiber, Layer, Option, Redacted, Ref, Schema, type Scope, Stream } from "effect"
import { SecureRandom } from "effect/crypto"
import { FakeClaudeSdk } from "../agent/FakeClaudeSdk.ts"
import { databaseLayer } from "../AssistantLive.ts"
import { AssistantConfig } from "../config/AssistantConfig.ts"
import {
  ChoiceId,
  ClientMessageId,
  CommandId,
  GhostThreadId,
  Initiator,
  MessageId,
  PersistentThreadId,
  RequestOpened,
  RequestResponse,
  ThreadEvent,
  type ThreadEventBody,
  type ThreadId,
  TurnDisposition,
  TurnEnded,
  TurnOutcome,
  TurnStarted,
  UserId,
  UserPart
} from "../protocol/ChatProtocol.ts"
import { Conversation } from "../protocol/ThreadFold.ts"
import { GhostHomes } from "../session/GhostHomes.ts"
import { ThreadSessions } from "../session/ThreadSessions.ts"
import { MessageAnchors } from "../thread/MessageAnchors.ts"
import { ThreadEventLog } from "../thread/ThreadEventLog.ts"
import { ThreadStorage } from "../thread/ThreadStorage.ts"
import { ToolGrants } from "../tools/ToolGrants.ts"
import { ToolIdentities } from "../tools/ToolIdentities.ts"
import { ThreadWriter } from "./ThreadWriter.ts"

class GhostHomesProbe extends Context.Service<GhostHomesProbe, {
  readonly released: Effect.Effect<ReadonlyArray<GhostThreadId>>
}>()("test/GhostHomesProbe") {}

const fakeHomes = Layer.effectContext(Effect.gen(function*() {
  const released = yield* Ref.make<ReadonlyArray<GhostThreadId>>([])

  const home = (ghost: GhostThreadId) =>
    Effect.acquireRelease(Effect.succeed({ CLAUDE_CONFIG_DIR: `/ghosts/${ghost}` }), () => Ref.update(released, Array.append(ghost)))

  return Context.make(GhostHomes, GhostHomes.of({ home })).pipe(
    Context.add(GhostHomesProbe, GhostHomesProbe.of({ released: Ref.get(released) }))
  )
}))

const testConfig = Layer.succeed(
  AssistantConfig,
  AssistantConfig.of({
    model: "claude-opus-5-5",
    databaseFile: ":memory:",
    workDirectory: "/nonexistent/work",
    claudeConfigDirectory: "/nonexistent/claude",
    ghostHomesDirectory: "/nonexistent/ghosts",
    timeZone: "America/Toronto",
    router: { url: "https://router.test/mcp", token: Redacted.make("router-secret") }
  })
)

const testLayer = ThreadWriter.layer.pipe(
  Layer.provideMerge(Layer.mergeAll(ThreadSessions.layer, SecureRandom.layerWebCrypto, fakeHomes, testConfig)),
  Layer.provideMerge(Layer.mergeAll(ThreadEventLog.layer, MessageAnchors.layer, ToolGrants.layer)),
  Layer.provideMerge(ThreadStorage.layer.pipe(Layer.provideMerge(databaseLayer(":memory:")))),
  Layer.provideMerge(FakeClaudeSdk.layer)
)

const test = <E>(name: string, body: () => Effect.Effect<void, E, Layer.Success<typeof testLayer> | Scope.Scope>) =>
  it.effect(name, () => body().pipe(Effect.provide(testLayer)))

const uuid = (n: number) => `6f1f3c52-55b8-4d3c-9d0a-${n.toString().padStart(12, "0")}`

const command = (n: number) => CommandId.make(uuid(n))

const message = (n: number) => ClientMessageId.make(uuid(1000 + n))

const threadId = PersistentThreadId.make("thread-1")

const ghost = GhostThreadId.make(`ghost_${uuid(9)}`)

const [PersonInitiator] = Initiator.members

const caller = { device: "web" as const, initiator: PersonInitiator.make({ userId: UserId.make("sth") }) }

const actor = { ...caller, channel: "screen" as const }

const [TextPart] = UserPart.members

const [AllowResponse, DenyResponse] = RequestResponse.members

const [CompletedOutcome, InterruptedOutcome] = TurnOutcome.members

const [Started, Queued, Steered] = TurnDisposition.members

const send = (sent: { readonly command: number; readonly message: ClientMessageId; readonly text: string; readonly mode?: "queue" | "steer"; readonly thread?: ThreadId }) => ({
  commandId: command(sent.command),
  threadId: sent.thread ?? threadId,
  messageId: sent.message,
  parts: [TextPart.make({ type: "text", text: sent.text })] as const,
  mode: sent.mode ?? "queue",
  settings: {},
  caller
})

const frames = {
  init: { type: "system", subtype: "init", session_id: "session-1", tools: [], mcp_servers: [] },
  text: (reply: { readonly uuid: string; readonly text: string; readonly answering?: string }) => ({
    type: "assistant",
    parent_tool_use_id: null,
    session_id: "session-1",
    uuid: reply.uuid,
    ...(reply.answering === undefined ? {} : { user_message_uuid: reply.answering }),
    message: { id: `msg_${reply.uuid}`, role: "assistant", content: [{ type: "text", text: reply.text }] }
  }),
  success: (totalCostUsd: number) => ({
    type: "result",
    subtype: "success",
    is_error: false,
    result: "done",
    total_cost_usd: totalCostUsd,
    usage: { input_tokens: 10, output_tokens: 5 }
  }),
  interrupted: { type: "result", subtype: "error_during_execution", is_error: true, errors: ["interrupted"] }
}

const gated = (gate: Deferred.Deferred<void>, then: ReadonlyArray<unknown>) =>
  Stream.unwrap(Effect.as(Deferred.await(gate), Stream.fromIterable(then)))

const isEvent = Schema.is(ThreadEvent)

const bodiesMatching = <B extends ThreadEventBody>(onThread: ThreadId, is: (body: ThreadEventBody) => body is B, count: number) =>
  ThreadEventLog.use((log) =>
    Stream.runCollect(log.follow({ threadId: onThread }).pipe(
      Stream.filter(isEvent),
      Stream.map((event) => event.body),
      Stream.filter(is),
      Stream.take(count)
    )))

const turnsEnded = (count: number, onThread: ThreadId = threadId) => bodiesMatching(onThread, Schema.is(TurnEnded), count)

const pathIds = (onThread: ThreadId = threadId) =>
  ThreadEventLog.use((log) =>
    Effect.map(log.snapshot(onThread), (state) => Array.map(Conversation.path(state.conversation), (entry) => entry.message.id)))

const createThread = (onThread: ThreadId = threadId) =>
  ThreadWriter.use((writer) => writer.createThread({ commandId: command(0), threadId: onThread, caller }))

const canUseTool = Effect.gen(function*() {
  const sdk = yield* FakeClaudeSdk
  const opened = yield* sdk.opened

  return yield* Effect.fromNullishOr(Array.head(opened).pipe(Option.getOrUndefined)?.canUseTool)
})

const askRouter = (toolUseID: string) =>
  Effect.flatMap(canUseTool, (ask) =>
    Effect.promise(() =>
      ask("mcp__router__call_tool", { tool: "budget/summary", arguments: {} }, {
        signal: new AbortController().signal,
        suggestions: [],
        toolUseID,
        requestId: `request-${toolUseID}`
      })
    ))

describe("ThreadWriter", () => {
  test("starts a turn at once on an idle thread, logs the reply, and answers a repeated command from the stored reply", () =>
    Effect.gen(function*() {
      const sdk = yield* FakeClaudeSdk
      const writer = yield* ThreadWriter
      const log = yield* ThreadEventLog
      const anchors = yield* MessageAnchors

      yield* sdk.reply([Stream.make(frames.init, frames.text({ uuid: "entry-1", text: "Hi." }), frames.success(0.25))])
      yield* createThread()

      const accepted = yield* writer.send(send({ command: 1, message: message(1), text: "hello" }))
      const [ended] = yield* turnsEnded(1)
      const repeated = yield* writer.send(send({ command: 1, message: message(1), text: "hello" }))
      const state = yield* log.snapshot(threadId)
      const promptAnchor = yield* anchors.anchorOf({ threadId, messageId: message(1) })
      const prompts = yield* sdk.requests

      assert.isTrue(Schema.is(Started)(accepted.disposition))
      assert.deepStrictEqual(repeated, accepted)
      assert.deepStrictEqual(yield* pathIds(), [message(1), MessageId.make("entry-1")])
      assert.deepStrictEqual(ended?.outcome, CompletedOutcome.make({}))
      assert.deepStrictEqual(state.run.cost, [{ amount: 0.25, currency: "USD", estimated: false }])
      assert.strictEqual(prompts.length, 1)
      assert.deepStrictEqual(Option.map(promptAnchor, (anchor) => anchor.entry), Option.some("entry-1"))
    }))

  test("queues a send while a turn runs and hands it to the SDK only after the turn ends", () =>
    Effect.gen(function*() {
      const sdk = yield* FakeClaudeSdk
      const writer = yield* ThreadWriter
      const log = yield* ThreadEventLog
      const gate = yield* Deferred.make<void>()

      yield* sdk.reply([
        gated(gate, [frames.text({ uuid: "entry-1", text: "One." }), frames.success(0.1)]),
        Stream.make(frames.text({ uuid: "entry-2", text: "Two." }), frames.success(0.3))
      ])
      yield* createThread()
      yield* writer.send(send({ command: 1, message: message(1), text: "first" }))

      const queued = yield* writer.send(send({ command: 2, message: message(2), text: "second" }))
      const whileRunning = yield* log.snapshot(threadId)
      const promptsWhileRunning = yield* sdk.requests

      yield* Deferred.succeed(gate, undefined)
      yield* turnsEnded(2)

      const after = yield* log.snapshot(threadId)
      const prompts = yield* sdk.requests

      assert.deepStrictEqual(queued.disposition, Queued.make({ position: 0 }))
      assert.deepStrictEqual(Array.map(whileRunning.run.queue, (item) => item.id), [message(2)])
      assert.strictEqual(promptsWhileRunning.length, 1)
      assert.deepStrictEqual(Array.map(prompts, (prompt) => prompt.prompt), ["first", "second"])
      assert.deepStrictEqual(yield* pathIds(), [message(1), MessageId.make("entry-1"), message(2), MessageId.make("entry-2")])
      assert.deepStrictEqual(after.run.queue, [])
      assert.deepStrictEqual(Array.map(after.run.cost, (cost) => cost.amount), [0.3])
    }))

  test("steers a running turn and settles the steer inside that turn when the turn takes it in", () =>
    Effect.gen(function*() {
      const sdk = yield* FakeClaudeSdk
      const writer = yield* ThreadWriter
      const log = yield* ThreadEventLog
      const gate = yield* Deferred.make<void>()

      yield* sdk.reply([gated(gate, [frames.text({ uuid: "entry-1", text: "Sure.", answering: message(2) }), frames.success(0.1)])])
      yield* createThread()

      const started = yield* writer.send(send({ command: 1, message: message(1), text: "first" }))
      const steered = yield* writer.send(send({ command: 2, message: message(2), text: "and also", mode: "steer" }))
      const handed = yield* sdk.steered

      yield* Deferred.succeed(gate, undefined)
      yield* turnsEnded(1)

      const state = yield* log.snapshot(threadId)
      const [turn] = yield* bodiesMatching(threadId, Schema.is(TurnStarted), 1)
      const turnId = yield* Effect.fromNullishOr(turn?.turnId)

      assert.deepStrictEqual<ReadonlyArray<string | undefined>>(Array.map(handed, (sent) => sent.uuid), [message(2)])
      assert.deepStrictEqual(started.disposition, Started.make({ turnId }))
      assert.deepStrictEqual(steered.disposition, Steered.make({ turnId }))
      assert.deepStrictEqual(yield* pathIds(), [message(1), message(2), MessageId.make("entry-1")])
      assert.strictEqual(state.conversation.messages[message(2)]?.message.turnId, turnId)
    }))

  test("stops with the queue held, and a steer the SDK still holds answers the next turn", () =>
    Effect.gen(function*() {
      const sdk = yield* FakeClaudeSdk
      const writer = yield* ThreadWriter
      const log = yield* ThreadEventLog

      yield* sdk.reply([Stream.never])
      yield* createThread()
      yield* writer.send(send({ command: 1, message: message(1), text: "first" }))
      yield* writer.send(send({ command: 2, message: message(2), text: "later" }))
      yield* writer.send(send({ command: 3, message: message(3), text: "actually", mode: "steer" }))
      yield* sdk.stillQueuedOnInterrupt([message(3)])
      yield* writer.stop({ commandId: command(4), threadId, queue: "hold", caller })
      yield* sdk.emit([frames.interrupted])

      const [interrupted] = yield* turnsEnded(1)

      yield* sdk.emit([frames.text({ uuid: "entry-3", text: "About that." }), frames.success(0.2)])
      yield* turnsEnded(2)

      const started = yield* bodiesMatching(threadId, Schema.is(TurnStarted), 2)
      const state = yield* log.snapshot(threadId)

      assert.deepStrictEqual(interrupted?.outcome, InterruptedOutcome.make({ by: "person" }))
      assert.deepStrictEqual(started[1]?.answers, [message(3)])
      assert.deepStrictEqual(Array.map(state.run.queue, (item) => item.id), [message(2)])
      assert.isTrue(state.run.queueHeld)
      assert.strictEqual(yield* sdk.interrupts, 1)
    }))

  test("opens a request for a router call, lets the first answer win, and remembers an always-allow as a grant", () =>
    Effect.gen(function*() {
      const sdk = yield* FakeClaudeSdk
      const writer = yield* ThreadWriter
      const log = yield* ThreadEventLog
      const grants = yield* ToolGrants
      const gate = yield* Deferred.make<void>()

      yield* sdk.reply([gated(gate, [frames.text({ uuid: "entry-1", text: "Done." }), frames.success(0.1)])])
      yield* createThread()
      yield* writer.send(send({ command: 1, message: message(1), text: "how is the budget" }))

      const asking = yield* Effect.forkChild(askRouter("call-1"))
      const [opened] = yield* bodiesMatching(threadId, Schema.is(RequestOpened), 1)
      const requestId = yield* Effect.fromNullishOr(opened?.request.id)

      yield* writer.respond({ commandId: command(2), threadId, requestId, response: AllowResponse.make({ remember: ChoiceId.make("thread") }), by: actor })

      const decision = yield* Fiber.join(asking)
      const late = yield* writer.respond({ commandId: command(3), threadId, requestId, response: DenyResponse.make({ interrupt: false }), by: actor }).pipe(Effect.flip)
      const second = yield* askRouter("call-2")
      const tool = ToolIdentities.of("mcp__router__call_tool", { tool: "budget/summary" })
      const grant = yield* grants.matching({ tool, toolDefinitionHash: ToolIdentities.definitionHash(tool), threadId })
      const state = yield* log.snapshot(threadId)

      yield* Deferred.succeed(gate, undefined)
      yield* turnsEnded(1)

      assert.strictEqual(decision?.behavior, "allow")
      assert.strictEqual(late._tag, "RequestClosed")
      assert.strictEqual(second?.behavior, "allow")
      assert.isTrue(Option.isSome(grant))
      assert.deepStrictEqual(Object.keys(state.requests.entries), [requestId])
    }))

  test("runs a ghost thread under its own Claude home and forgets it on close", () =>
    Effect.gen(function*() {
      const sdk = yield* FakeClaudeSdk
      const writer = yield* ThreadWriter
      const log = yield* ThreadEventLog
      const homes = yield* GhostHomesProbe

      yield* sdk.reply([Stream.make(frames.text({ uuid: "entry-1", text: "Boo." }), frames.success(0.1))])
      yield* createThread(ghost)
      yield* writer.send(send({ command: 1, message: message(1), text: "hello", thread: ghost }))
      yield* turnsEnded(1, ghost)

      const environments = yield* sdk.environments
      const options = yield* sdk.opened

      yield* writer.closeGhost(ghost)

      const released = yield* homes.released
      const forgotten = yield* log.snapshot(ghost)

      assert.deepStrictEqual(environments, [{ CLAUDE_CONFIG_DIR: `/ghosts/${ghost}` }])
      assert.strictEqual(Array.head(options).pipe(Option.getOrUndefined)?.persistSession, true)
      assert.deepStrictEqual(released, [ghost])
      assert.isFalse(forgotten.meta.created)
    }))
})
