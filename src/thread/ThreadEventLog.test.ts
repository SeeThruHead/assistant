import { assert, describe, it } from "@effect/vitest"
import { Array, DateTime, Deferred, Effect, Fiber, Layer, Option, Schema, Stream } from "effect"
import { databaseLayer } from "../AssistantLive.ts"
import {
  CommandId,
  GhostThreadId,
  Initiator,
  PersistentThreadId,
  QueueChanged,
  Sequence,
  ThreadEvent,
  type ThreadEventBody,
  type ThreadId,
  ThreadSignal,
  ThreadSignalBody,
  type ThreadStreamItem
} from "../protocol/ChatProtocol.ts"
import { ThreadFold } from "../protocol/ThreadFold.ts"
import { bodyOf, LogSteps } from "../protocol/ThreadLogArbitrary.ts"
import { ThreadEventLog } from "./ThreadEventLog.ts"
import { ThreadStorage } from "./ThreadStorage.ts"

const storage = ThreadStorage.layer.pipe(Layer.provideMerge(databaseLayer(":memory:")))

const freshLog = ThreadEventLog.layer.pipe(Layer.provideMerge(storage))

const threadA = PersistentThreadId.make("thread-a")

const ghost = GhostThreadId.make("ghost_6f1f3c52-55b8-4d3c-9d0a-0b8f3f6f8c01")

const [, , , , , , SystemInitiator] = Initiator.members

const marker = (held: boolean): ThreadEventBody => QueueChanged.make({ items: [], held })

const batchOf = (threadId: ThreadId, bodies: ReadonlyArray<ThreadEventBody>) => ({
  threadId,
  device: null,
  initiator: SystemInitiator.make({}),
  bodies
})

const [StatusSignal] = ThreadSignalBody.members

const thinking = (threadId: ThreadId) =>
  ThreadSignal.make({ threadId, at: DateTime.makeUnsafe(0), turnId: null, body: StatusSignal.make({ phase: "thinking" }) })

const isEvent = Schema.is(ThreadEvent)

const eventsOnly = (items: ReadonlyArray<ThreadStreamItem>) => Array.filter(items, isEvent)

const followFrom = (log: ThreadEventLog["Service"], cursor: { readonly threadId: ThreadId; readonly after: number }) =>
(count: number) =>
  Stream.runCollect(
    log.follow({ threadId: cursor.threadId, after: Sequence.make(cursor.after) }).pipe(Stream.filter(isEvent), Stream.take(count))
  )

const storedThrough = (log: ThreadEventLog["Service"], cursor: { readonly threadId: ThreadId; readonly after: number; readonly last: number }) =>
  Stream.runCollect(
    log.follow({ threadId: cursor.threadId, after: Sequence.make(cursor.after) }).pipe(
      Stream.filter(isEvent),
      Stream.takeUntil((event) => event.seq >= cursor.last)
    )
  )

const strictlyIncreasing = (seqs: ReadonlyArray<number>) =>
  Array.every(Array.zip(seqs, Array.drop(seqs, 1)), ([earlier, later]) => earlier < later)

const Flags = Schema.Array(Schema.Boolean).check(Schema.isMaxLength(12))

describe("ThreadEventLog", () => {
  it.effect.prop(
    "numbers each thread's events with strictly increasing seqs",
    { appends: Schema.Array(Schema.Literals(["thread-a", "thread-b", "thread-c"])).check(Schema.isMaxLength(20)) },
    ({ appends }) =>
      Effect.gen(function*() {
        const log = yield* ThreadEventLog
        const threads = Array.map(appends, (name) => PersistentThreadId.make(name))

        yield* Effect.forEach(threads, (threadId) => log.append(batchOf(threadId, [marker(true)])), { discard: true })

        const perThread = yield* Effect.forEach(Array.dedupe(threads), (threadId) =>
          followFrom(log, { threadId, after: 0 })(Array.filter(threads, (named) => named === threadId).length))

        return Array.every(perThread, (events) => strictlyIncreasing(Array.map(events, (event) => event.seq)))
      }).pipe(Effect.provide(freshLog))
  )

  it.effect.prop(
    "replay after a cursor followed by live appends equals the whole log after that cursor",
    { before: Flags, after: Flags, cut: Schema.Int.check(Schema.isBetween({ minimum: 0, maximum: 12 })) },
    ({ before, after, cut }) =>
      Effect.gen(function*() {
        const log = yield* ThreadEventLog
        const cursor = { threadId: threadA, after: Math.min(cut, before.length) }
        const expected = before.length - cursor.after + after.length

        yield* Effect.forEach(before, (held) => log.append(batchOf(threadA, [marker(held)])), { discard: true })

        const following = yield* Effect.forkChild(followFrom(log, cursor)(expected))

        yield* Effect.forEach(after, (held) => log.append(batchOf(threadA, [marker(held)])), { discard: true })

        const replayedThenLive = yield* Fiber.join(following)
        const wholeLog = yield* followFrom(log, cursor)(expected)

        assert.deepStrictEqual(replayedThenLive, wholeLog)
        assert.deepStrictEqual(
          Array.map(wholeLog, (event) => event.body),
          Array.map(Array.appendAll(Array.drop(before, cursor.after), after), marker)
        )
      }).pipe(Effect.provide(freshLog))
  )

  it.effect.prop(
    "replaying the compacted log after any cursor gives the state of the whole log (F6)",
    { steps: LogSteps },
    ({ steps }) =>
      Effect.gen(function*() {
        const log = yield* ThreadEventLog
        const appended = yield* Effect.forEach(steps, (step) => log.append(batchOf(threadA, [bodyOf(step)])))
        const compactedLog = Array.flatten(appended)

        yield* log.compact(threadA)

        const sentinel = yield* log.append(batchOf(threadA, [marker(true)]))
        const wholeLog = Array.appendAll(compactedLog, sentinel)
        const whole = ThreadFold.replay(ThreadFold.empty(threadA), wholeLog)

        const resumed = yield* Effect.forEach(Array.makeBy(compactedLog.length + 1, (cut) => cut), (cut) =>
          Effect.gen(function*() {
            const prefix = ThreadFold.replay(ThreadFold.empty(threadA), Array.take(wholeLog, cut))
            const rest = yield* storedThrough(log, { threadId: threadA, after: cut, last: wholeLog.length })

            return ThreadFold.replay(prefix, rest)
          }))

        Array.forEach(resumed, (state) => assert.deepStrictEqual(state, whole))
        assert.deepStrictEqual(yield* log.snapshot(threadA), whole)
      }).pipe(Effect.provide(freshLog))
  )

  it.effect("stores a command's reply with its events, which all carry the command id", () =>
    Effect.gen(function*() {
      const log = yield* ThreadEventLog
      const commandId = CommandId.make("2b0f9a8e-3c41-4f7a-9d55-7e1c6a0b9f10")

      const before = yield* log.replyOf({ threadId: threadA, commandId })
      const events = yield* log.commit({ ...batchOf(threadA, [marker(true), marker(false)]), commandId, reply: { position: 2 } })
      const after = yield* log.replyOf({ threadId: threadA, commandId })

      assert.isTrue(Option.isNone(before))
      assert.deepStrictEqual(after, Option.some({ position: 2 }))
      assert.deepStrictEqual(Array.map(events, (event) => event.commandId), [commandId, commandId])
    }).pipe(Effect.provide(freshLog)))

  it.effect("refuses a cursor ahead of the head and names the head", () =>
    Effect.gen(function*() {
      const log = yield* ThreadEventLog

      yield* log.append(batchOf(threadA, [marker(true)]))

      const expired = yield* Stream.runCollect(log.follow({ threadId: threadA, after: Sequence.make(5) })).pipe(
        Effect.catchTag("ThreadEventLogError", Effect.die),
        Effect.flip
      )

      assert.strictEqual(expired._tag, "CursorExpired")
      assert.strictEqual(expired.head, 1)
    }).pipe(Effect.provide(freshLog)))

  it.effect("sends signals to live followers only and never stores them", () =>
    Effect.gen(function*() {
      const log = yield* ThreadEventLog
      const caughtUp = yield* Deferred.make<void>()

      yield* log.signal(thinking(ghost))
      yield* log.append(batchOf(threadA, [marker(true)]))

      const following = yield* Effect.forkChild(Stream.runCollect(
        log.follow({ threadId: threadA }).pipe(
          Stream.tap(() => Deferred.succeed(caughtUp, undefined)),
          Stream.take(2)
        )
      ))

      yield* Deferred.await(caughtUp)
      yield* log.signal(thinking(ghost))
      yield* log.signal(thinking(threadA))

      const live = yield* Fiber.join(following)
      const replayed = yield* followFrom(log, { threadId: threadA, after: 0 })(1)

      assert.deepStrictEqual(Array.map(live, (item) => item._tag), ["Event", "Signal"])
      assert.strictEqual(eventsOnly(live).length, replayed.length)
    }).pipe(Effect.provide(freshLog)))

  it.effect("keeps a ghost thread out of the durable database and forgets it on close", () =>
    Effect.gen(function*() {
      const log = yield* ThreadEventLog
      const durable = (yield* ThreadStorage).durable

      yield* log.append(batchOf(ghost, [marker(true)]))

      const durableRows = yield* durable<{ readonly n: number }>`SELECT COUNT(*) AS n FROM thread_events`
      const before = yield* log.snapshot(ghost)

      yield* log.forget(ghost)

      const after = yield* log.snapshot(ghost)

      assert.deepStrictEqual(durableRows, [{ n: 0 }])
      assert.isTrue(before.run.queueHeld)
      assert.deepStrictEqual(after, ThreadFold.empty(ghost))
    }).pipe(Effect.provide(freshLog)))
})
