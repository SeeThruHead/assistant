import { assert, describe, it } from "@effect/vitest"
import { Array, Effect, Option, Record, Schema } from "effect"
import { PersistentThreadId, Sequence, type ThreadEvent, type ThreadState, Usage } from "./ChatProtocol.ts"
import { Conversation, Requests, ThreadFold, UsageTotals } from "./ThreadFold.ts"
import { eventsOf, LogSteps } from "./ThreadLogArbitrary.ts"

const thread = PersistentThreadId.make("thread-laws")

const replayAll = (events: ReadonlyArray<ThreadEvent>) => ThreadFold.replay(ThreadFold.empty(thread), events)

const withoutSeqs = (state: ThreadState) => ({
  ...state,
  cursor: null,
  conversation: {
    ...state.conversation,
    messages: Record.map(state.conversation.messages, (entry) => ({ ...entry, settledAt: Sequence.make(0) }))
  }
})

const Cut = Schema.Int.check(Schema.isBetween({ minimum: 0, maximum: 30 }))

const Gaps = Schema.Array(Schema.Int.check(Schema.isBetween({ minimum: 1, maximum: 5 }))).check(Schema.isMaxLength(30))

const renumbered = (events: ReadonlyArray<ThreadEvent>, gaps: ReadonlyArray<number>) =>
  Array.map(events, (event, index) => ({
    ...event,
    seq: Sequence.make(Array.reduce(Array.take(gaps, index + 1), index + 1, (seq, gap) => seq + gap))
  }))

const leafIsVisibleOrNull = (state: ThreadState) =>
  state.conversation.activeLeaf === null || Conversation.isVisible(state.conversation, state.conversation.activeLeaf)

const statesAfterEachEvent = (events: ReadonlyArray<ThreadEvent>) =>
  Array.scan(events, ThreadFold.empty(thread), ThreadFold.apply)

describe("ThreadFold", () => {
  it.effect.prop("re-delivering applied events changes nothing (F1)", { steps: LogSteps, cut: Cut }, ({ steps, cut }) =>
    Effect.sync(() => {
      const events = eventsOf(thread, steps)
      const state = replayAll(events)

      assert.deepStrictEqual(ThreadFold.replay(state, Array.take(events, cut)), state)
    }))

  it.effect.prop("replaying in two batches equals replaying once (F2)", { steps: LogSteps, cut: Cut }, ({ steps, cut }) =>
    Effect.sync(() => {
      const events = eventsOf(thread, steps)
      const [first, second] = Array.splitAt(events, cut)

      assert.deepStrictEqual(ThreadFold.replay(replayAll(first), second), replayAll(events))
    }))

  it.effect.prop("gaps in seq change nothing but the seqs held (F3)", { steps: LogSteps, gaps: Gaps }, ({ steps, gaps }) =>
    Effect.sync(() => {
      const events = eventsOf(thread, steps)
      const gapped = renumbered(events, gaps)

      assert.deepStrictEqual(withoutSeqs(replayAll(gapped)), withoutSeqs(replayAll(events)))
    }))

  it.effect.prop("a settled message leaves no preview behind (F4)", { steps: LogSteps }, ({ steps }) =>
    Effect.sync(() => {
      const state = replayAll(eventsOf(thread, steps))
      const settledIds = Record.keys(state.conversation.messages)

      assert.isTrue(Array.every(settledIds, (id) => !Record.has(state.run.previews, id)))
    }))

  it.effect.prop(
    "a retracted id never comes back and the active leaf is always visible or null (F5)",
    { steps: LogSteps },
    ({ steps }) =>
      Effect.sync(() => {
        const states = statesAfterEachEvent(eventsOf(thread, steps))
        const final = Option.getOrElse(Array.last(states), () => ThreadFold.empty(thread))
        const retracted = Record.keys(final.conversation.retracted)

        assert.isTrue(Array.every(states, leafIsVisibleOrNull))
        assert.isTrue(Array.every(retracted, (id) => !Record.has(final.conversation.messages, id)))
      })
  )

  it.effect.prop("a request leaves Open at most once (F8)", { steps: LogSteps }, ({ steps }) =>
    Effect.sync(() => {
      const states = statesAfterEachEvent(eventsOf(thread, steps))

      const closedEntries = (state: ThreadState) =>
        Record.filter(state.requests.entries, (entry) => !Requests.isOpen(entry.status))

      const transitions = Array.zip(states, Array.drop(states, 1))

      assert.isTrue(Array.every(transitions, ([before, after]) =>
        Array.every(Record.toEntries(closedEntries(before)), ([id, entry]) =>
          Option.exists(Record.get(after.requests.entries, id), (later) => later === entry)
        )
      ))
    }))

  it.effect.prop("usage combines associatively with an empty identity (F11)", { a: Usage, b: Usage, c: Usage }, ({ a, b, c }) =>
    Effect.sync(() => {
      const { combine, empty } = UsageTotals

      assert.deepStrictEqual(combine(combine(a, b), c), combine(a, combine(b, c)))
      assert.deepStrictEqual(combine(a, empty), a)
      assert.deepStrictEqual(combine(empty, a), a)
    }))
})
