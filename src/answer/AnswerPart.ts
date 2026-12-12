import { ViewTree } from "@sth-pocket/protocol"
import { Schema } from "effect"

export const ToolCallId = Schema.String.pipe(Schema.brand("ToolCallId"))
export type ToolCallId = typeof ToolCallId.Type

export const AnswerPart = Schema.TaggedUnion({
  TextDelta: { text: Schema.String },
  ToolCallStarted: { callId: ToolCallId, name: Schema.String, summary: Schema.String },
  ToolCallFinished: { callId: ToolCallId, name: Schema.String, status: Schema.Literals(["ok", "error"]) },
  ViewShown: { view: ViewTree.View },
  Failed: { message: Schema.String }
})

export type AnswerPart = typeof AnswerPart.Type

export const AnswerPartJson = Schema.fromJsonString(Schema.toCodecJson(AnswerPart))
