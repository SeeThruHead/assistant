import { Actor, Apps, Conversation, Ids, Message, MessagePart, ProtocolError, Requests, Rpcs, Run, ThreadEvent, ThreadId, ThreadList, ThreadMeta } from "@chat-primitives/core/protocol"
import { assert, describe, it } from "@effect/vitest"
import { Array, Context, DateTime, Deferred, Effect, Fiber, Layer, Option, Redacted, Ref, Schema, type Scope, Stream } from "effect"
import { TestClock } from "effect/testing"
import { SecureRandom } from "effect/crypto"
import { FakeClaudeSdk } from "../agent/FakeClaudeSdk.ts"
import { databaseLayer } from "../AssistantLive.ts"
import { AssistantConfig } from "../config/AssistantConfig.ts"
import { GhostHomes } from "../session/GhostHomes.ts"
import { ThreadSessions } from "../session/ThreadSessions.ts"
import { MessageAnchors } from "../thread/MessageAnchors.ts"
import { ThreadEventLog } from "../thread/ThreadEventLog.ts"
import { ThreadStorage } from "../thread/ThreadStorage.ts"
import { FakeRouterClient } from "../mcp/FakeRouterClient.ts"
import { ToolDefinitions } from "../tools/ToolDefinitions.ts"
import { ToolGrants } from "../tools/ToolGrants.ts"
import { ToolIdentities } from "../tools/ToolIdentities.ts"
import { PendingSteers } from "./PendingSteers.ts"
import { ThreadWriter } from "./ThreadWriter.ts"

class GhostHomesProbe extends Context.Service<GhostHomesProbe, {
  readonly released: Effect.Effect<ReadonlyArray<ThreadId.GhostThreadId>>
}>()("test/GhostHomesProbe") {}

const fakeHomes = Layer.effectContext(Effect.gen(function*() {
  const released = yield* Ref.make<ReadonlyArray<ThreadId.GhostThreadId>>([])

  const home = (ghost: ThreadId.GhostThreadId) =>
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
  Layer.provideMerge(Layer.mergeAll(ThreadEventLog.layer, MessageAnchors.layer, ToolGrants.layer, PendingSteers.layer, ToolDefinitions.layer)),
  Layer.provideMerge(ThreadStorage.layer.pipe(Layer.provideMerge(databaseLayer(":memory:")))),
  Layer.provideMerge(Layer.mergeAll(FakeClaudeSdk.layer, FakeRouterClient.layer))
)

const test = <E>(name: string, body: () => Effect.Effect<void, E, Layer.Success<typeof testLayer> | Scope.Scope>) =>
  it.effect(name, () => body().pipe(Effect.provide(testLayer)))

const uuid = (n: number) => `6f1f3c52-55b8-4d3c-9d0a-${n.toString().padStart(12, "0")}`

const command = (n: number) => Ids.CommandId.make(uuid(n))

const message = (n: number) => Ids.ClientMessageId.make(uuid(1000 + n))

const threadId = ThreadId.PersistentThreadId.make("thread-1")

const ghost = ThreadId.GhostThreadId.make(`ghost_${uuid(9)}`)

const [PersonInitiator] = Actor.Initiator.members

const caller = { device: "web" as const, initiator: PersonInitiator.make({ userId: Ids.UserId.make("sth") }) }

const actor = { ...caller, channel: "screen" as const }

const [TextPart] = MessagePart.UserPart.members

const [AllowResponse, DenyResponse, , , PlanRejectedResponse, FormSubmittedResponse] = Requests.RequestResponse.members

const [CompletedOutcome, InterruptedOutcome] = Run.TurnOutcome.members

const [Started, Queued, Steered] = Rpcs.TurnDisposition.members

const send = (sent: { readonly command: number; readonly message: typeof Ids.ClientMessageId.Type; readonly text: string; readonly mode?: "queue" | "steer"; readonly thread?: ThreadId.ThreadId }) => ({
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

const isEvent = Schema.is(ThreadEvent.ThreadEvent)

const bodiesMatching = <B extends ThreadEvent.ThreadEventBody>(onThread: ThreadId.ThreadId, is: (body: ThreadEvent.ThreadEventBody) => body is B, count: number) =>
  ThreadEventLog.use((log) =>
    Stream.runCollect(log.follow({ threadId: onThread }).pipe(
      Stream.filter(isEvent),
      Stream.map((event) => event.body),
      Stream.filter(is),
      Stream.take(count)
    )))

const turnsEnded = (count: number, onThread: ThreadId.ThreadId = threadId) => bodiesMatching(onThread, Schema.is(Run.TurnEnded), count)

const pathIds = (onThread: ThreadId.ThreadId = threadId) =>
  ThreadEventLog.use((log) =>
    Effect.map(log.snapshot(onThread), (state) => Array.map(Conversation.path(state.conversation), (entry) => entry.message.id)))

const createThread = (onThread: ThreadId.ThreadId = threadId) =>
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

const elicit = (request: { readonly serverName: string; readonly message: string; readonly mode: "form" | "url"; readonly requestedSchema?: Record<string, unknown>; readonly url?: string; readonly elicitationId?: string }) =>
  Effect.gen(function*() {
    const sdk = yield* FakeClaudeSdk
    const opened = yield* sdk.opened
    const onElicitation = yield* Effect.fromNullishOr(Array.head(opened).pipe(Option.getOrUndefined)?.onElicitation)

    return yield* Effect.promise(() => onElicitation(request, { signal: new AbortController().signal, requestId: "elicitation-request" }))
  })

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
      assert.deepStrictEqual(yield* pathIds(), [message(1), Ids.MessageId.make("entry-1")])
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
      assert.isAtMost(promptsWhileRunning.length, 1)
      assert.deepStrictEqual(Array.map(prompts, (prompt) => prompt.prompt), ["first", "second"])
      assert.deepStrictEqual(yield* pathIds(), [message(1), Ids.MessageId.make("entry-1"), message(2), Ids.MessageId.make("entry-2")])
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
      const [turn] = yield* bodiesMatching(threadId, Schema.is(Run.TurnStarted), 1)
      const turnId = yield* Effect.fromNullishOr(turn?.turnId)

      assert.deepStrictEqual<ReadonlyArray<string | undefined>>(Array.map(handed, (sent) => sent.uuid), [message(2)])
      assert.deepStrictEqual(started.disposition, Started.make({ turnId }))
      assert.deepStrictEqual(steered.disposition, Steered.make({ turnId }))
      assert.deepStrictEqual(yield* pathIds(), [message(1), message(2), Ids.MessageId.make("entry-1")])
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
      const stopping = yield* Effect.forkChild(writer.stop({ commandId: command(4), threadId, queue: "hold", caller }))

      yield* bodiesMatching(threadId, Schema.is(Run.QueueChanged), 2)
      yield* sdk.emit([frames.interrupted])
      yield* Fiber.join(stopping)

      const [interrupted] = yield* turnsEnded(1)

      yield* sdk.emit([frames.text({ uuid: "entry-3", text: "About that." }), frames.success(0.2)])
      yield* turnsEnded(2)

      const started = yield* bodiesMatching(threadId, Schema.is(Run.TurnStarted), 2)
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
      const [opened] = yield* bodiesMatching(threadId, Schema.is(Requests.RequestOpened), 1)
      const requestId = yield* Effect.fromNullishOr(opened?.request.id)

      yield* writer.respond({ commandId: command(2), threadId, requestId, response: AllowResponse.make({ remember: Ids.ChoiceId.make("thread") }), by: actor })

      const decision = yield* Fiber.join(asking)
      const late = yield* writer.respond({ commandId: command(3), threadId, requestId, response: DenyResponse.make({ interrupt: false }), by: actor }).pipe(Effect.flip)
      const second = yield* askRouter("call-2")
      const tool = ToolIdentities.of("mcp__router__call_tool", { tool: "budget/summary" })
      const current = yield* ToolDefinitions.use((definitions) => definitions.current(tool))
      const grant = yield* grants.matching({ tool, toolDefinitionHash: current.hash, threadId })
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

  test("ends a stopped turn as interrupted when no result arrives within the grace period", () =>
    Effect.gen(function*() {
      const sdk = yield* FakeClaudeSdk
      const writer = yield* ThreadWriter

      yield* sdk.reply([Stream.never])
      yield* createThread()
      yield* writer.send(send({ command: 1, message: message(1), text: "first" }))
      const stopping = yield* Effect.forkChild(writer.stop({ commandId: command(2), threadId, queue: "hold", caller }))
      const waiting = yield* Effect.forkChild(turnsEnded(1))

      yield* bodiesMatching(threadId, Schema.is(Run.QueueChanged), 1)
      yield* TestClock.adjust("16 seconds")
      yield* Fiber.join(stopping)

      const [ended] = yield* Fiber.join(waiting)

      assert.deepStrictEqual(ended?.outcome, InterruptedOutcome.make({ by: "person" }))
    }))

  test("asks again with the change when a granted router tool's definition changes", () =>
    Effect.gen(function*() {
      const sdk = yield* FakeClaudeSdk
      const router = yield* FakeRouterClient
      const writer = yield* ThreadWriter
      const budget = { server: "budget", name: "summary" }

      yield* router.define(budget, { name: "summary", description: "The month's budget." })
      yield* sdk.reply([Stream.never])
      yield* createThread()
      yield* writer.send(send({ command: 1, message: message(1), text: "how is the budget" }))

      const first = yield* Effect.forkChild(askRouter("call-1"))
      const [opened] = yield* bodiesMatching(threadId, Schema.is(Requests.RequestOpened), 1)
      const firstId = yield* Effect.fromNullishOr(opened?.request.id)

      yield* writer.respond({ commandId: command(2), threadId, requestId: firstId, response: AllowResponse.make({ remember: Ids.ChoiceId.make("thread") }), by: actor })
      yield* Fiber.join(first)
      yield* router.define(budget, { name: "summary", description: "The month's budget, with savings goals." })
      yield* TestClock.adjust("2 minutes")

      const second = yield* Effect.forkChild(askRouter("call-2"))
      const both = yield* bodiesMatching(threadId, Schema.is(Requests.RequestOpened), 2)
      const changed = Option.flatMap(Option.fromNullishOr(both[1]?.request.body), Option.liftPredicate(Schema.is(Requests.RequestBody.cases.Permission)))
      const secondId = yield* Effect.fromNullishOr(both[1]?.request.id)

      yield* writer.respond({ commandId: command(3), threadId, requestId: secondId, response: DenyResponse.make({ interrupt: false }), by: actor })
      yield* Fiber.join(second)

      assert.deepStrictEqual(Option.map(changed, (body) => body.definitionChanged?.diff), Option.some("Changed: description."))
    }))

  test("after a restart, withdraws open requests, ends the open turn and re-offers an accepted steer", () =>
    Effect.gen(function*() {
      const sdk = yield* FakeClaudeSdk
      const writer = yield* ThreadWriter
      const log = yield* ThreadEventLog
      const steers = yield* PendingSteers
      const turnId = Ids.TurnId.make("turn_before_restart")
      const requestId = Ids.RequestId.make("plan:1")
      const steerParts = [TextPart.make({ type: "text", text: "and also" })] as const

      yield* createThread()
      yield* log.append({
        threadId,
        device: null,
        initiator: caller.initiator,
        bodies: [
          Conversation.MessageSettled.make({
            message: { id: message(1), parentId: null, turnId, author: Message.Author.cases.Person.make({ userId: Ids.UserId.make("sth") }), parts: [TextPart.make({ type: "text", text: "first" })], createdAt: DateTime.makeUnsafe(0), aborted: false }
          }),
          Run.TurnStarted.make({ turnId, answers: [message(1)] }),
          Requests.RequestOpened.make({
            request: {
              id: requestId,
              origin: Requests.RequestOrigin.cases.Turn.make({ turnId }),
              anchor: { messageId: null, toolCallId: null },
              openedAt: DateTime.makeUnsafe(0),
              channels: ["screen"],
              mayNotRespond: [],
              body: Requests.RequestBody.cases.Plan.make({ plan: "Do it", editable: false })
            }
          }),
          Run.TurnSteered.make({ turnId, messageId: message(2) })
        ]
      })
      yield* steers.accept({ threadId, id: message(2), parts: steerParts, caller })
      yield* sdk.reply([Stream.make(frames.text({ uuid: "entry-2", text: "About that." }), frames.success(0.1))])
      yield* writer.recover

      const [interrupted, answered] = yield* turnsEnded(2)
      const [withdrawn] = yield* bodiesMatching(threadId, Schema.is(Requests.RequestWithdrawn), 1)
      const started = yield* bodiesMatching(threadId, Schema.is(Run.TurnStarted), 2)
      const prompts = yield* sdk.requests
      const stillPending = yield* steers.of(threadId)

      assert.deepStrictEqual(interrupted?.outcome, InterruptedOutcome.make({ by: "system" }))
      assert.deepStrictEqual(answered?.outcome, CompletedOutcome.make({}))
      assert.deepStrictEqual(withdrawn, Requests.RequestWithdrawn.make({ requestId, reason: "interrupted" }))
      assert.deepStrictEqual(started[1]?.answers, [message(2)])
      assert.deepStrictEqual(Array.map(prompts, (prompt) => prompt.prompt), ["and also"])
      assert.deepStrictEqual(stillPending, [])
    }))

  test("regenerates a reply as a sibling in a forked session that drops the old turn, and selects branches back", () =>
    Effect.gen(function*() {
      const sdk = yield* FakeClaudeSdk
      const writer = yield* ThreadWriter
      const log = yield* ThreadEventLog

      yield* sdk.reply([
        Stream.make(frames.text({ uuid: "entry-1", text: "One." }), frames.success(0.1)),
        Stream.make(frames.text({ uuid: "entry-2", text: "Two." }), frames.success(0.1)),
        Stream.make(frames.text({ uuid: "entry-3", text: "Two, again." }), frames.success(0.1))
      ])
      yield* createThread()
      yield* writer.send(send({ command: 1, message: message(1), text: "first" }))
      yield* turnsEnded(1)
      yield* writer.send(send({ command: 2, message: message(2), text: "second" }))
      yield* turnsEnded(2)

      const regenerated = yield* writer.regenerate({ commandId: command(3), threadId, messageId: Ids.MessageId.make("entry-2"), caller })
      yield* turnsEnded(3)

      const opened = yield* sdk.opened
      const prompts = yield* sdk.requests
      const afterRegenerate = yield* pathIds()
      const state = yield* log.snapshot(threadId)
      const missing = yield* writer.selectBranch({ commandId: command(4), threadId, leafId: Ids.MessageId.make("nowhere"), caller }).pipe(Effect.flip)

      yield* writer.selectBranch({ commandId: command(5), threadId, leafId: Ids.MessageId.make("entry-2"), caller })

      const forked = Array.last(opened).pipe(Option.getOrUndefined)

      assert.strictEqual(regenerated.messageId, Ids.MessageId.make("entry-2"))
      assert.deepStrictEqual(afterRegenerate, [message(1), Ids.MessageId.make("entry-1"), message(2), Ids.MessageId.make("entry-3")])
      assert.deepStrictEqual(Array.map(Conversation.siblings(state.conversation, Ids.MessageId.make("entry-3")), (entry) => entry.message.id), [Ids.MessageId.make("entry-2"), Ids.MessageId.make("entry-3")])
      assert.deepStrictEqual([forked?.resume, forked?.resumeSessionAt, forked?.forkSession, forked?.resumeDropsTurn], ["session-1", "entry-1", true, message(2)])
      assert.strictEqual(prompts[2]?.prompt, "second")
      assert.notStrictEqual(prompts[2]?.uuid, message(2))
      assert.strictEqual(missing._tag, "MessageNotFound")
      assert.deepStrictEqual(yield* pathIds(), [message(1), Ids.MessageId.make("entry-1"), message(2), Ids.MessageId.make("entry-2")])
    }))

  test("forks a thread at a message, replays the fork command, and refuses a taken thread id", () =>
    Effect.gen(function*() {
      const sdk = yield* FakeClaudeSdk
      const writer = yield* ThreadWriter
      const log = yield* ThreadEventLog
      const anchors = yield* MessageAnchors
      const copy = ThreadId.PersistentThreadId.make("thread-2")

      yield* sdk.reply([Stream.make(frames.text({ uuid: "entry-1", text: "One." }), frames.success(0.1))])
      yield* createThread()
      yield* writer.send(send({ command: 1, message: message(1), text: "first" }))
      yield* turnsEnded(1)

      const fork = { commandId: command(2), threadId, atMessageId: Ids.MessageId.make("entry-1"), newThreadId: copy, caller }
      const made = yield* writer.fork(fork)
      const again = yield* writer.fork(fork)
      const taken = yield* writer.fork({ ...fork, commandId: command(3) }).pipe(Effect.flip)
      const fromGhost = yield* writer.fork({ ...fork, commandId: command(4), threadId: ghost }).pipe(Effect.flip)
      const state = yield* log.snapshot(copy)
      const anchor = yield* anchors.anchorOf({ threadId: copy, messageId: Ids.MessageId.make("entry-1") })

      assert.strictEqual(made, copy)
      assert.strictEqual(again, copy)
      assert.strictEqual(taken._tag, "ThreadExists")
      assert.strictEqual(fromGhost._tag, "ThreadIsGhost")
      assert.deepStrictEqual(state.meta.forkedFrom, { threadId, atMessageId: Ids.MessageId.make("entry-1") })
      assert.deepStrictEqual(yield* pathIds(copy), [message(1), Ids.MessageId.make("entry-1")])
      assert.deepStrictEqual(Option.map(anchor, (kept) => kept.entry), Option.some("entry-1"))
    }))

  test("renames, shares and deletes a thread, and refuses retention on a ghost", () =>
    Effect.gen(function*() {
      const writer = yield* ThreadWriter
      const log = yield* ThreadEventLog

      yield* createThread()
      yield* createThread(ghost)
      yield* writer.threadAction({ commandId: command(1), threadId, action: ThreadList.ThreadAction.cases.Rename.make({ title: "Budget" }), caller })

      const shared = yield* writer.threadAction({ commandId: command(2), threadId, action: ThreadList.ThreadAction.cases.Share.make({ expiresAt: null }), caller })
      const ghostRetention = yield* writer.threadAction({
        commandId: command(3),
        threadId: ghost,
        action: ThreadList.ThreadAction.cases.SetRetention.make({ retention: ThreadMeta.Retention.cases.Indefinite.make({}) }),
        caller
      }).pipe(Effect.flip)
      const named = yield* log.snapshot(threadId)

      yield* writer.threadAction({ commandId: command(4), threadId, action: ThreadList.ThreadAction.cases.Delete.make({}), caller })

      const afterDelete = yield* writer.send(send({ command: 5, message: message(1), text: "hello" })).pipe(Effect.flip)

      assert.strictEqual(named.meta.title, "Budget")
      assert.strictEqual(shared._tag, "Shared")
      assert.strictEqual(named.meta.shares.length, 1)
      assert.strictEqual(ghostRetention._tag, "ThreadIsGhost")
      assert.strictEqual(afterDelete._tag, "ThreadNotFound")
    }))

  test("hands a secret to the SDK without ever writing it to the thread log", () =>
    Effect.gen(function*() {
      const sdk = yield* FakeClaudeSdk
      const writer = yield* ThreadWriter
      const log = yield* ThreadEventLog

      yield* sdk.reply([Stream.never])
      yield* createThread()
      yield* writer.send(send({ command: 1, message: message(1), text: "connect my bank" }))

      const asking = yield* Effect.forkChild(elicit({
        serverName: "bank",
        message: "The bank needs an API token.",
        mode: "form",
        requestedSchema: { type: "object", properties: { token: { type: "string", writeOnly: true, title: "API token" } } }
      }))
      const [opened] = yield* bodiesMatching(threadId, Schema.is(Requests.RequestOpened), 1)
      const requestId = yield* Effect.fromNullishOr(opened?.request.id)
      const mismatch = yield* writer.respond({ commandId: command(2), threadId, requestId, response: AllowResponse.make({ remember: null }), by: actor }).pipe(Effect.flip)

      yield* writer.provideSecret({ commandId: command(3), threadId, requestId, value: Redacted.make("s3cret-value"), by: actor })

      const answer = yield* Fiber.join(asking)
      const logged = yield* Stream.runCollect(log.follow({ threadId }).pipe(Stream.filter(isEvent), Stream.take(5)))

      assert.deepStrictEqual(opened?.request.body, Requests.RequestBody.cases.Secret.make({ label: "API token", reason: "The bank needs an API token." }))
      assert.strictEqual(mismatch._tag, "RequestMismatch")
      assert.deepStrictEqual(answer, { action: "accept", content: { token: "s3cret-value" } })
      assert.isFalse(JSON.stringify(logged).includes("s3cret-value"))
    }))

  test("asks the person a form, accepts a sign-in link at once and resolves it when the SDK says it completed", () =>
    Effect.gen(function*() {
      const sdk = yield* FakeClaudeSdk
      const writer = yield* ThreadWriter

      yield* sdk.reply([Stream.never])
      yield* createThread()
      yield* writer.send(send({ command: 1, message: message(1), text: "set things up" }))

      const form = yield* Effect.forkChild(elicit({
        serverName: "calendar",
        message: "Which calendar?",
        mode: "form",
        requestedSchema: { type: "object", properties: { calendar: { type: "string" } } }
      }))
      const [formOpened] = yield* bodiesMatching(threadId, Schema.is(Requests.RequestOpened), 1)
      const formId = yield* Effect.fromNullishOr(formOpened?.request.id)

      yield* writer.respond({ commandId: command(2), threadId, requestId: formId, response: FormSubmittedResponse.make({ values: { calendar: "home" } }), by: actor })

      const formAnswer = yield* Fiber.join(form)
      const signIn = yield* elicit({ serverName: "github", message: "Sign in to GitHub.", mode: "url", url: "https://github.test/login", elicitationId: "elicit-1" })

      yield* sdk.emit([{ type: "system", subtype: "elicitation_complete", mcp_server_name: "github", elicitation_id: "elicit-1" }])

      const [resolved] = yield* bodiesMatching(threadId, Schema.is(Requests.RequestResolved), 2).pipe(Effect.map(Array.drop(1)))

      assert.deepStrictEqual(formAnswer, { action: "accept", content: { calendar: "home" } })
      assert.deepStrictEqual(signIn, { action: "accept", content: {} })
      assert.deepStrictEqual(resolved, Requests.RequestResolved.make({ requestId: Ids.RequestId.make("elicitation:elicit-1"), resolution: Requests.Resolution.cases.Completed.make({}) }))
    }))

  test("asks the person to approve a plan and passes rejection feedback back to the agent", () =>
    Effect.gen(function*() {
      const sdk = yield* FakeClaudeSdk
      const writer = yield* ThreadWriter

      yield* sdk.reply([Stream.never])
      yield* createThread()
      yield* writer.send(send({ command: 1, message: message(1), text: "plan it" }))

      const asking = yield* Effect.forkChild(Effect.flatMap(canUseTool, (ask) =>
        Effect.promise(() => ask("ExitPlanMode", { plan: "1. Do it" }, { signal: new AbortController().signal, suggestions: [], toolUseID: "plan-1", requestId: "request-plan-1" }))))
      const [opened] = yield* bodiesMatching(threadId, Schema.is(Requests.RequestOpened), 1)
      const requestId = yield* Effect.fromNullishOr(opened?.request.id)

      yield* writer.respond({ commandId: command(2), threadId, requestId, response: PlanRejectedResponse.make({ feedback: "Smaller steps." }), by: actor })

      const decision = yield* Fiber.join(asking)

      assert.deepStrictEqual(opened?.request.body, Requests.RequestBody.cases.Plan.make({ plan: "1. Do it", editable: true }))
      assert.deepStrictEqual(decision, { behavior: "deny", message: "Smaller steps.", interrupt: false })
    }))

  test("calls a router tool for an app after the person allows it, and gives the app's context to the next turn", () =>
    Effect.gen(function*() {
      const sdk = yield* FakeClaudeSdk
      const router = yield* FakeRouterClient
      const writer = yield* ThreadWriter
      const log = yield* ThreadEventLog
      const toolCallId = Ids.ToolCallId.make("app-call-1")
      const refresh = { server: "budget", name: "refresh" }

      yield* router.define(refresh, { name: "refresh", description: "Refresh the budget." })
      yield* router.answer(refresh, [{ type: "text", text: "refreshed" }])
      yield* sdk.reply([Stream.make(frames.text({ uuid: "entry-2", text: "Noted." }), frames.success(0.1))])
      yield* createThread()
      yield* log.append({
        threadId,
        device: null,
        initiator: caller.initiator,
        bodies: [Conversation.MessageSettled.make({
          message: {
            id: Ids.MessageId.make("entry-1"),
            parentId: null,
            turnId: null,
            author: Message.Author.cases.Agent.make({ agentId: Ids.AgentId.make("assistant") }),
            parts: [{ type: "mcp-app", toolCallId, serverName: "budget", toolName: "show", resourceUri: "ui://budget/show", visibility: ["model", "app"] }],
            createdAt: DateTime.makeUnsafe(0),
            aborted: false
          }
        })]
      })

      const unknown = yield* writer.mcpAppCall({ commandId: command(1), threadId, toolCallId: Ids.ToolCallId.make("nope"), call: Apps.McpAppCall.cases.UpdateModelContext.make({ content: [] }), caller }).pipe(Effect.flip)
      const calling = yield* Effect.forkChild(writer.mcpAppCall({ commandId: command(2), threadId, toolCallId, call: Apps.McpAppCall.cases.CallTool.make({ name: "refresh", arguments: {} }), caller }))
      const [opened] = yield* bodiesMatching(threadId, Schema.is(Requests.RequestOpened), 1)
      const requestId = yield* Effect.fromNullishOr(opened?.request.id)

      yield* writer.respond({ commandId: command(3), threadId, requestId, response: AllowResponse.make({ remember: null }), by: actor })

      const result = yield* Fiber.join(calling)

      yield* writer.mcpAppCall({ commandId: command(4), threadId, toolCallId, call: Apps.McpAppCall.cases.UpdateModelContext.make({ content: [{ type: "text", text: "Groceries over budget" }] }), caller })
      yield* writer.send(send({ command: 5, message: message(1), text: "what now" }))
      yield* turnsEnded(1)

      const prompts = yield* sdk.requests

      assert.deepStrictEqual(unknown, new ProtocolError.McpAppRefused({ reason: "unknown-tool-call" }))
      assert.strictEqual(opened?.request.origin._tag, "App")
      assert.deepStrictEqual(result, Apps.McpAppResult.cases.ToolResult.make({ result: { content: [{ type: "text", text: "refreshed" }] }, isError: false }))
      assert.isTrue(prompts[0]?.prompt.includes("Groceries over budget"))
    }))
})
