import { Conversation, Ids, Message, ProtocolError, Requests, Rpcs, Run, ThreadEvent, ThreadId, type ThreadState } from "@chat-primitives/core/protocol"
import { ReferenceThread } from "@chat-primitives/core/protocol/testing"
import { assert, describe, it } from "@effect/vitest"
import { Array, Effect, Exit, Fiber, Option, Record, Schema, Stream } from "effect"
import * as ScriptedAgent from "./testing/ScriptedAgent.ts"
import { type ChatClient, ServerUnderTest } from "./testing/ServerUnderTest.ts"

const threadId = ThreadId.PersistentThreadId.make("journey-thread")

const uuid = (n: number) => `9b2c7e10-4f3a-4c55-8e21-${n.toString().padStart(12, "0")}`

const command = (n: number) => Ids.CommandId.make(uuid(n))

const message = (n: number) => Ids.ClientMessageId.make(uuid(1000 + n))

const [CompletedOutcome, InterruptedOutcome] = Run.TurnOutcome.members

const [Started, , Steered] = Rpcs.TurnDisposition.members

const allow = Requests.RequestResponse.cases.Allow.make({ remember: null })

const deny = Requests.RequestResponse.cases.Deny.make({ interrupt: false })

const send = (client: ChatClient, sent: { readonly n: number; readonly mode?: "queue" | "steer" }) =>
  client.send({
    commandId: command(sent.n),
    threadId,
    messageId: message(sent.n),
    parts: [{ type: "text", text: `message ${sent.n}` }],
    mode: sent.mode ?? "queue",
    settings: {}
  })

const isEvent = Schema.is(ThreadEvent.ThreadEvent)

const eventsUntil = (client: ChatClient, input: { readonly after?: Ids.Sequence; readonly last: (body: ThreadEvent.ThreadEventBody) => boolean }) =>
  client.subscribe({ threadId, ...(input.after === undefined ? {} : { after: input.after }) }).pipe(
    Stream.filter(isEvent),
    Stream.takeUntil((event) => input.last(event.body)),
    Stream.runCollect
  )

const logOf = (client: ChatClient) =>
  Effect.flatMap(client.snapshot({ threadId }), (state) =>
    client.subscribe({ threadId }).pipe(Stream.filter(isEvent), Stream.takeUntil((event) => event.seq >= (state.cursor ?? 0)), Stream.runCollect))

const replyTexts = (state: ThreadState.ThreadState) =>
  Conversation.path(state.conversation)
    .filter((entry) => Message.Author.guards.Agent(entry.message.author))
    .flatMap((entry) => entry.message.parts.flatMap((part) => (part.type === "text" ? [part.text] : [])))

const lastReply = (state: ThreadState.ThreadState) =>
  Option.getOrThrow(Array.findLast(Conversation.path(state.conversation), (entry) => Message.Author.guards.Agent(entry.message.author))).message.id

const outcomes = (log: ReadonlyArray<ThreadEvent.ThreadEvent>) =>
  Array.flatMap(log, (event) => (Schema.is(Run.TurnEnded)(event.body) ? [event.body.outcome] : []))

const journey = <A, E>(name: string, body: (input: { readonly server: ServerUnderTest["Service"]; readonly client: ChatClient; readonly agent: ScriptedAgent.Agent }) => Effect.Effect<A, E>) =>
  it.live(name, () =>
    Effect.gen(function*() {
      const server = yield* ServerUnderTest
      const client = yield* server.connect("json")
      const agent = yield* ScriptedAgent.make({ server })

      yield* client.createThread({ commandId: command(0), threadId })
      yield* body({ server, client, agent })
    }).pipe(Effect.provide(ServerUnderTest.layer)), 30_000)

describe("chat server journeys over a real socket and SQLite file", () => {
  journey("a sent message starts a turn, streams a preview and settles the reply", ({ client, agent }) =>
    Effect.gen(function*() {
      const watching = yield* Effect.forkChild(eventsUntil(client, { last: Schema.is(Run.TurnEnded) }))
      const accepted = yield* send(client, { n: 1 })

      yield* agent.streamPreview(threadId, "Thinking")
      yield* agent.finishTurn(threadId)

      const seen = Array.map(yield* Fiber.join(watching), (event) => event.body._tag)
      const state = yield* client.snapshot({ threadId })

      assert.isTrue(Schema.is(Started)(accepted.disposition))
      assert.includeMembers(seen, ["TurnStarted", "PreviewStarted", "PreviewStreamed", "MessageSettled", "TurnEnded"])
      assert.deepStrictEqual(replyTexts(state), ["Done."])
      assert.deepStrictEqual(Record.keys(state.run.previews), [])
    }))

  journey("a second client resumes from a cursor taken mid-turn and sees exactly the rest", ({ server, client, agent }) =>
    Effect.gen(function*() {
      const watching = yield* Effect.forkChild(eventsUntil(client, { last: Schema.is(Run.TurnEnded) }))

      yield* send(client, { n: 1 })
      yield* agent.streamPreview(threadId, "Halfway")

      const beforeDrop = yield* eventsUntil(client, { last: Schema.is(Run.PreviewStreamed) })
      const cursor = Option.getOrThrow(Array.last(beforeDrop)).seq
      const reconnected = yield* server.connect("ndjson")
      const resumed = yield* Effect.forkChild(eventsUntil(reconnected, { after: cursor, last: Schema.is(Run.TurnEnded) }))

      yield* agent.finishTurn(threadId)

      const rest = yield* Fiber.join(resumed)
      const seenLive = yield* Fiber.join(watching)

      assert.deepStrictEqual(rest, Array.filter(seenLive, (event) => event.seq > cursor))
      assert.deepStrictEqual(outcomes(rest), [CompletedOutcome.make({})])
    }))

  journey("stop holds, clears or continues the queue", ({ client }) =>
    Effect.gen(function*() {
      yield* send(client, { n: 1 })
      yield* send(client, { n: 2 })
      yield* client.stop({ commandId: command(10), threadId, queue: "hold" })

      const held = yield* client.snapshot({ threadId })

      yield* client.resumeQueue({ commandId: command(11), threadId })

      const resumed = yield* client.snapshot({ threadId })

      yield* send(client, { n: 3 })
      yield* client.stop({ commandId: command(12), threadId, queue: "clear" })

      const cleared = yield* client.snapshot({ threadId })

      yield* send(client, { n: 4 })
      yield* send(client, { n: 5 })
      yield* client.stop({ commandId: command(13), threadId, queue: "continue" })

      const continued = yield* client.snapshot({ threadId })
      const log = yield* logOf(client)

      assert.isTrue(held.run.queueHeld)
      assert.deepStrictEqual(Array.map(held.run.queue, (item) => item.id), [message(2)])
      assert.strictEqual(held.run.openTurn, null)
      assert.deepStrictEqual(resumed.run.openTurn?.answers, [message(2)])
      assert.deepStrictEqual(cleared.run.queue, [])
      assert.strictEqual(cleared.run.openTurn, null)
      assert.deepStrictEqual(continued.run.openTurn?.answers, [message(5)])
      assert.deepStrictEqual(outcomes(log), Array.makeBy(3, () => InterruptedOutcome.make({ by: "person" })))
    }))

  journey("a steer accepted before a restart is answered after it", ({ server, client, agent }) =>
    Effect.gen(function*() {
      yield* send(client, { n: 1 })

      const steered = yield* send(client, { n: 2, mode: "steer" })

      yield* server.restart
      yield* agent.finishTurn(threadId)

      const afterRestart = yield* server.connect("json")
      const state = yield* afterRestart.snapshot({ threadId })
      const log = yield* logOf(afterRestart)
      const started = Array.flatMap(log, (event) => (Schema.is(Run.TurnStarted)(event.body) ? [event.body.answers] : []))

      assert.isTrue(Schema.is(Steered)(steered.disposition))
      assert.deepStrictEqual(started, [[message(1)], [message(2)]])
      assert.deepStrictEqual(outcomes(log), [InterruptedOutcome.make({ by: "system" }), CompletedOutcome.make({})])
      assert.deepStrictEqual(replyTexts(state), ["Done."])
    }))

  journey("regenerating a reply adds a sibling and makes it the active branch", ({ client, agent }) =>
    Effect.gen(function*() {
      yield* send(client, { n: 1 })
      yield* agent.finishTurn(threadId)

      const first = lastReply(yield* client.snapshot({ threadId }))

      yield* client.regenerate({ commandId: command(2), threadId, messageId: first, settings: {} })
      yield* agent.finishTurn(threadId)

      const state = yield* client.snapshot({ threadId })
      const second = lastReply(state)

      assert.notStrictEqual(second, first)
      assert.deepStrictEqual(Array.map(Conversation.siblings(state.conversation, second), (entry) => entry.message.id).sort(), [first, second].sort())
      assert.strictEqual(state.conversation.activeLeaf, second)
    }))

  journey("a permission request answered from two clients takes the first answer", ({ server, client, agent }) =>
    Effect.gen(function*() {
      const phone = yield* server.connect("ndjson")

      yield* send(client, { n: 1 })
      yield* agent.openRequest(threadId, ReferenceThread.permissionBody)

      const opened = yield* client.snapshot({ threadId })
      const requestId = Option.getOrThrow(Array.head(Record.keys(opened.requests.entries))) as Ids.RequestId
      const answers = yield* Effect.all([
        Effect.exit(client.respond({ commandId: command(20), threadId, requestId, response: allow, by: ReferenceThread.personActor })),
        Effect.exit(phone.respond({ commandId: command(21), threadId, requestId, response: deny, by: ReferenceThread.personActor }))
      ], { concurrency: "unbounded" })
      const winner = Array.findFirstIndex(answers, Exit.isSuccess)
      const loser = Option.flatMap(Option.map(winner, (index) => 1 - index), (index) => Array.get(answers, index))
      const resolved = (yield* client.snapshot({ threadId })).requests.entries[requestId]

      assert.strictEqual(Array.filter(answers, Exit.isSuccess).length, 1)
      assert.isTrue(Option.exists(loser, (exit) => Exit.isFailure(exit) && Option.exists(Exit.findErrorOption(exit), Schema.is(ProtocolError.RequestClosed))))
      assert.deepStrictEqual(
        resolved?.status,
        { _tag: "Resolved", resolution: { _tag: "Responded", response: Option.getOrThrow(winner) === 0 ? allow : deny, by: ReferenceThread.personActor } }
      )
    }))
})
