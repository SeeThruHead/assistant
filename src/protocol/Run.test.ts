import { assert, describe, it } from "@effect/vitest"
import { Arbitrary, Array, Option, Record } from "effect"
import { Response } from "effect/ai"
import { MessageId, TurnId } from "./Ids.ts"
import { Author } from "./Message.ts"
import * as Run from "./Run.ts"
import { ThreadEventBody } from "./ThreadEvent.ts"
import * as Usage from "./Usage.ts"
import * as EventLog from "./testing/EventLog.ts"
import * as Reference from "./testing/ReferenceThread.ts"

const at = Reference.instantAt(1)

const applyAll = (state: Run.RunState, bodies: ReadonlyArray<Run.RunEvent>): Run.RunState =>
  Array.reduce(bodies, state, (current, body) => Run.apply(current, { body, at }))

const turnId = TurnId.make("turn-1")

const messageId = MessageId.make("reply-1")

const started = Run.TurnStarted.make({ turnId, answers: [MessageId.make("prompt-1")] })

const previewing = Run.PreviewStarted.make({
  messageId,
  turnId,
  parentId: null,
  author: Author.cases.Agent.make({ agentId: Reference.agent })
})

const streamed = (part: Run.PreviewPart) => Run.PreviewStreamed.make({ messageId, part })

const delta = (type: "text-delta" | "reasoning-delta", id: string, text: string): Run.PreviewPart =>
  Response.makePart(type, { id, delta: text })

const partsOf = (state: Run.RunState) =>
  Option.getOrElse(
    Option.map(Record.get(state.previews, messageId), (preview) => preview.parts),
    () => []
  )

describe("Run", () => {
  it.prop(
    "F10: QueueChanged is idempotent and the last one wins, held included",
    [Arbitrary.array(Arbitrary.schema(Run.QueueChanged), { minLength: 1, maxLength: 4 })],
    ([changes]) => {
      const once = applyAll(Run.empty, changes)

      Option.match(Array.last(changes), {
        onNone: () => assert.deepStrictEqual(once, Run.empty),
        onSome: (last) => {
          assert.deepStrictEqual(once.queue, last.items)
          assert.strictEqual(once.queueHeld, last.held)
          assert.deepStrictEqual(applyAll(once, [last]), once)
        }
      })
    }
  )

  it.prop("F11: run usage is the combine of every TurnEnded usage in the log", [EventLog.arbitrary], ([log]) => {
    const usages = log.flatMap((event) =>
      ThreadEventBody.matchOrElse(
        event.body,
        { TurnEnded: (ended) => Option.toArray(Option.fromUndefinedOr(ended.usage)) },
        () => []
      )
    )

    assert.deepStrictEqual(EventLog.replayAll(log).run.usage, Usage.reducer.combineAll(usages))
  })

  it("joins deltas of the same kind and id into one part and keeps everything else in order", () => {
    const state = applyAll(Run.empty, [
      started,
      previewing,
      streamed(delta("text-delta", "t", "Hel")),
      streamed(delta("reasoning-delta", "t", "think")),
      streamed(delta("text-delta", "t", "lo")),
      streamed(Response.makePart("text-end", { id: "t" })),
      streamed(delta("text-delta", "u", "!"))
    ])

    assert.deepStrictEqual(
      partsOf(state).map((part) => [
        part.type,
        part.type === "text-delta" || part.type === "reasoning-delta" ? part.delta : ""
      ]),
      [
        ["text-delta", "Hello"],
        ["reasoning-delta", "think"],
        ["text-end", ""],
        ["text-delta", "!"]
      ]
    )
  })

  it("keeps the first preview when one starts twice and ignores parts for an unknown message", () => {
    const state = applyAll(Run.empty, [started, previewing, streamed(delta("text-delta", "t", "a")), previewing])

    assert.strictEqual(partsOf(state).length, 1)
    assert.deepStrictEqual(applyAll(Run.empty, [streamed(delta("text-delta", "t", "a"))]), Run.empty)
  })

  it("ends only the open turn, dropping its previews and counting its usage and cost", () => {
    const running = applyAll(Run.empty, [started, previewing])
    const usage = { inputTokens: 1, outputTokens: 2, cacheReadTokens: 3, cacheWriteTokens: 4 }
    const cost = { amount: 0.5, currency: "USD", estimated: false }
    const stranger = Run.TurnEnded.make({
      turnId: TurnId.make("another"),
      outcome: Run.TurnOutcome.cases.Completed.make({})
    })
    const ended = applyAll(running, [
      Run.TurnEnded.make({ turnId, outcome: Run.TurnOutcome.cases.Completed.make({}), usage, cost })
    ])
    const endedQuietly = applyAll(running, [
      Run.TurnEnded.make({ turnId, outcome: Run.TurnOutcome.cases.Completed.make({}) })
    ])

    assert.deepStrictEqual(applyAll(running, [stranger]), running)
    assert.isNull(ended.openTurn)
    assert.deepStrictEqual(ended.previews, {})
    assert.deepStrictEqual(ended.usage, usage)
    assert.deepStrictEqual(ended.cost, [cost])
    assert.deepStrictEqual(endedQuietly.usage, Usage.empty)
    assert.deepStrictEqual(endedQuietly.cost, [])
  })

  it("records a steer once and forgets it when a turn answers it", () => {
    const steer = Run.TurnSteered.make({ turnId, messageId: MessageId.make(Reference.uuidAt(9)) })
    const steered = applyAll(Run.empty, [started, steer, steer])
    const answered = applyAll(steered, [
      Run.TurnStarted.make({ turnId: TurnId.make("turn-2"), answers: [steer.messageId] })
    ])

    assert.deepStrictEqual(steered.steers, [steer.messageId])
    assert.deepStrictEqual(answered.steers, [])
  })

  it("forgets nothing when no preview has those ids", () => {
    const running = applyAll(Run.empty, [started, previewing])

    assert.strictEqual(Run.forget(running, [MessageId.make("other")]), running)
    assert.deepStrictEqual(Run.forget(running, [messageId]).previews, {})
  })
})
