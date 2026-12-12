import { assert, describe, it } from "@effect/vitest"
import { Array, Effect, Fiber, Layer, Schema, Stream } from "effect"
import { databaseLayer } from "../AssistantLive.ts"
import { TurnId } from "../conversation/Conversation.ts"
import { ThreadId } from "./Thread.ts"
import { AppendOutcome, CommandId, type NewThreadEvent, ThreadEventLog, ThreadSeq } from "./ThreadEventLog.ts"

const freshLog = ThreadEventLog.layer.pipe(Layer.provide(databaseLayer(":memory:")))

const threadA = ThreadId.make("thread-a")

const note = (thread: ThreadId, n: number, extra: Partial<NewThreadEvent> = {}): NewThreadEvent => ({
  thread,
  origin: "user",
  kind: "note",
  body: { n },
  ...extra
})

const followFrom = (log: ThreadEventLog["Service"], cursor: { readonly thread: ThreadId; readonly after: number }) => (count: number) =>
  Stream.runCollect(log.follow({ thread: cursor.thread, after: ThreadSeq.make(cursor.after) }).pipe(Stream.take(count)))

const strictlyIncreasing = (seqs: ReadonlyArray<number>) =>
  Array.every(Array.zip(seqs, Array.drop(seqs, 1)), ([earlier, later]) => earlier < later)

const SmallInts = Schema.Array(Schema.Int.check(Schema.isBetween({ minimum: 1, maximum: 1000 }))).check(Schema.isMaxLength(12))

describe("ThreadEventLog", () => {
  it.effect.prop(
    "numbers each thread's events with strictly increasing seqs",
    { appends: Schema.Array(Schema.Literals(["thread-a", "thread-b", "thread-c"])).check(Schema.isMaxLength(20)) },
    ({ appends }) =>
      Effect.gen(function*() {
        const log = yield* ThreadEventLog
        const threads = Array.map(appends, (name) => ThreadId.make(name))

        yield* Effect.forEach(threads, (thread, n) => log.append(note(thread, n)), { discard: true })

        const perThread = yield* Effect.forEach(Array.dedupe(threads), (thread) =>
          followFrom(log, { thread, after: 0 })(Array.filter(threads, (named) => named === thread).length)
        )

        return Array.every(perThread, (events) => strictlyIncreasing(Array.map(events, (event) => event.seq)))
      }).pipe(Effect.provide(freshLog))
  )

  it.effect.prop(
    "replay after a cursor followed by live appends equals the whole log after that cursor",
    { before: SmallInts, after: SmallInts, cut: Schema.Int.check(Schema.isBetween({ minimum: 0, maximum: 12 })) },
    ({ before, after, cut }) =>
      Effect.gen(function*() {
        const log = yield* ThreadEventLog
        const cursor = { thread: threadA, after: Math.min(cut, before.length) }
        const expected = before.length - cursor.after + after.length

        yield* Effect.forEach(before, (n) => log.append(note(threadA, n)), { discard: true })

        const following = yield* Effect.forkChild(followFrom(log, cursor)(expected))

        yield* Effect.forEach(after, (n) => log.append(note(threadA, n)), { discard: true })

        const replayedThenLive = yield* Fiber.join(following)
        const wholeLog = yield* followFrom(log, cursor)(expected)

        assert.deepStrictEqual(replayedThenLive, wholeLog)
        assert.deepStrictEqual(
          Array.map(wholeLog, (event) => event.body),
          Array.map(Array.appendAll(Array.drop(before, cursor.after), after), (n) => ({ n }))
        )
      }).pipe(Effect.provide(freshLog))
  )

  it.effect.prop(
    "appending a command id that is already in the log does nothing",
    { commands: Schema.Array(Schema.Literals(["c1", "c2", "c3"])).check(Schema.isMaxLength(12)) },
    ({ commands }) =>
      Effect.gen(function*() {
        const log = yield* ThreadEventLog

        const outcomes = yield* Effect.forEach(commands, (command, n) =>
          log.append(note(threadA, n, { command: CommandId.make(command) }))
        )

        yield* log.append(note(threadA, -1))

        const distinct = Array.dedupe(commands)
        const logged = yield* followFrom(log, { thread: threadA, after: 0 })(distinct.length + 1)

        assert.strictEqual(Array.filter(outcomes, AppendOutcome.$is("Appended")).length, distinct.length)
        assert.deepStrictEqual(Array.map(logged, (event) => event.body), [
          ...Array.map(distinct, (command) => ({ n: commands.indexOf(command) })),
          { n: -1 }
        ])
      }).pipe(Effect.provide(freshLog))
  )

  it.effect("compacts a settled turn's streamed deltas and expires cursors that point into them", () =>
    Effect.gen(function*() {
      const log = yield* ThreadEventLog
      const turn = TurnId.make("turn-1")

      yield* log.append(note(threadA, 1))
      yield* log.append(note(threadA, 2, { kind: "PartStreamed", streamedFor: turn }))
      yield* log.append(note(threadA, 3, { kind: "PartStreamed", streamedFor: turn }))
      yield* log.append(note(threadA, 4, { kind: "PartSettled" }))
      yield* log.compactTurn({ thread: threadA, turn })

      const fromStart = yield* followFrom(log, { thread: threadA, after: 0 })(2)
      const beforeDeltas = yield* followFrom(log, { thread: threadA, after: 1 })(1)
      const expired = yield* Effect.flip(followFrom(log, { thread: threadA, after: 2 })(1))

      assert.deepStrictEqual(Array.map(fromStart, (event) => [event.seq, event.kind]), [[1, "note"], [4, "PartSettled"]])
      assert.deepStrictEqual(Array.map(beforeDeltas, (event) => event.seq), [4])
      assert.strictEqual(expired._tag, "CursorExpired")
    }).pipe(Effect.provide(freshLog)))
})
