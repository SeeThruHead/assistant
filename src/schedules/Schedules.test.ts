import { assert, describe, it } from "@effect/vitest"
import { Ids, ViewTree } from "@sth-pocket/protocol"
import { Effect, Fiber, Layer, Option, Stream } from "effect"
import { TestClock } from "effect/testing"
import { AnswerPart } from "../answer/AnswerPart.ts"
import { Assistant } from "../assistant/Assistant.ts"
import { Schedules } from "./Schedules.ts"

const briefView = AnswerPart.cases.ViewShown.make({
  view: {
    schemaVersion: ViewTree.schemaVersion,
    root: ViewTree.TextNode.make({
      id: Ids.NodeId.make("today"),
      fallback: "Nothing on today.",
      text: "Nothing on today.",
      style: "body"
    })
  }
})

const answeringAssistant = Layer.succeed(
  Assistant,
  Assistant.of({
    ask: () => Stream.make(briefView),
    resumeUnfinished: Effect.void
  })
)

const schedules = Schedules.layer.pipe(Layer.provide(answeringAssistant))

describe("Schedules", () => {
  it.effect("sends the morning brief at 07:30 in Toronto, and not before", () =>
    Effect.gen(function*() {
      const { messages } = yield* Schedules
      const firstMessage = yield* Effect.forkChild(Stream.runHead(messages))

      yield* Effect.yieldNow
      yield* TestClock.adjust("749 minutes")

      assert.isUndefined(firstMessage.pollUnsafe())

      yield* TestClock.adjust("2 minutes")

      const message = Option.getOrThrow(yield* Fiber.join(firstMessage))

      assert.strictEqual(message.title, "Morning brief")
      assert.strictEqual(message.turn, "morning-brief-1970-01-01")
      assert.deepStrictEqual(message.parts, [briefView])
    }).pipe(Effect.provide(schedules)))
})
