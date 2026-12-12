import { assert, describe, it } from "@effect/vitest"
import { Conversation, Ids, ViewTree } from "@sth-pocket/protocol"
import { Effect, Option, Stream } from "effect"
import { AnswerPart, ToolCallId } from "../answer/AnswerPart.ts"
import * as ProtocolAnswer from "./ProtocolAnswer.ts"

const viewId = Ids.ViewId.make("77777777-7777-4777-8777-777777777777")

const view: ViewTree.View = {
  schemaVersion: ViewTree.schemaVersion,
  root: ViewTree.TextNode.make({ id: Ids.NodeId.make("left"), fallback: "$40 left", text: "$40 left", style: "body" })
}

const callId = ToolCallId.make("toolu_1")

const toProtocol = (parts: ReadonlyArray<AnswerPart>) =>
  Stream.fromIterable(parts).pipe(
    Stream.map((part) => ({ part, viewId })),
    Stream.mapAccum(ProtocolAnswer.start, ProtocolAnswer.step, { onHalt: ProtocolAnswer.finish }),
    Stream.runCollect
  )

const toolCall = (status: ViewTree.ToolCallStatus) =>
  Conversation.ToolCallPart.make({
    call: { id: Ids.ToolCallId.make("toolu_1"), name: "router call_tool", status, summary: "budget/GetMonth" }
  })

describe("ProtocolAnswer", () => {
  it.effect("keeps a tool call's summary when it finishes and ends a good answer with one finished part", () =>
    Effect.gen(function*() {
      const parts = yield* toProtocol([
        AnswerPart.cases.TextDelta.make({ text: "Checking " }),
        AnswerPart.cases.ToolCallStarted.make({ callId, name: "router call_tool", summary: "budget/GetMonth" }),
        AnswerPart.cases.ToolCallFinished.make({ callId, name: "router call_tool", status: "ok" }),
        AnswerPart.cases.TextDelta.make({ text: "" }),
        AnswerPart.cases.ViewShown.make({ view })
      ])

      assert.deepStrictEqual(parts, [
        Conversation.TextDelta.make({ text: "Checking " }),
        toolCall("running"),
        toolCall("done"),
        Conversation.ViewPart.make({ viewId, view }),
        Conversation.FinishedPart.make({ reason: "done" })
      ])
    }))

  it.effect("ends a failed answer once, with the failure as text, and drops anything after it", () =>
    Effect.gen(function*() {
      const parts = yield* toProtocol([
        AnswerPart.cases.Failed.make({ message: "max turns reached" }),
        AnswerPart.cases.TextDelta.make({ text: "late" })
      ])

      assert.deepStrictEqual(parts, [
        Conversation.TextDelta.make({ text: "max turns reached" }),
        Conversation.FinishedPart.make({ reason: "failed" })
      ])
    }))

  it("builds a message body from the text and keeps the last view", () => {
    const parts = [
      AnswerPart.cases.TextDelta.make({ text: " Good morning. " }),
      AnswerPart.cases.ViewShown.make({ view }),
      AnswerPart.cases.TextDelta.make({ text: "Two habits due." })
    ]

    assert.strictEqual(ProtocolAnswer.bodyOf(parts), "Good morning. Two habits due.")
    assert.deepStrictEqual(ProtocolAnswer.lastView(parts), Option.some(view))
  })
})
