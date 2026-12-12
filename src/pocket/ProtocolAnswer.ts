import { Conversation, Ids, type ViewTree } from "@sth-pocket/protocol"
import { Array, HashMap, Option } from "effect"
import { AnswerPart } from "../answer/AnswerPart.ts"

export type Progress = {
  readonly summaries: HashMap.HashMap<string, string>
  readonly failed: boolean
}

export type NumberedPart = {
  readonly part: AnswerPart
  readonly viewId: Ids.ViewId
}

type Step = readonly [Progress, ReadonlyArray<Conversation.AnswerPart>]

export const start = (): Progress => ({ summaries: HashMap.empty(), failed: false })

const toolCall = (call: {
  readonly id: string
  readonly name: string
  readonly status: ViewTree.ToolCallStatus
  readonly summary: string
}) =>
  Conversation.ToolCallPart.make({
    call: { id: Ids.ToolCallId.make(call.id), name: call.name, status: call.status, summary: call.summary }
  })

const textDelta = (text: string): ReadonlyArray<Conversation.AnswerPart> =>
  text === "" ? [] : [Conversation.TextDelta.make({ text })]

const advance = (progress: Progress, numbered: NumberedPart): Step =>
  AnswerPart.match(numbered.part, {
    TextDelta: ({ text }): Step => [progress, textDelta(text)],
    ToolCallStarted: ({ callId, name, summary }): Step => [
      { ...progress, summaries: HashMap.set(progress.summaries, callId, summary) },
      [toolCall({ id: callId, name, status: "running", summary })]
    ],
    ToolCallFinished: ({ callId, name, status }): Step => [
      { ...progress, summaries: HashMap.remove(progress.summaries, callId) },
      [toolCall({
        id: callId,
        name,
        status: status === "ok" ? "done" : "failed",
        summary: Option.getOrElse(HashMap.get(progress.summaries, callId), () => "")
      })]
    ],
    ViewShown: ({ view }): Step => [progress, [Conversation.ViewPart.make({ viewId: numbered.viewId, view })]],
    Failed: ({ message }): Step => [
      { ...progress, failed: true },
      [...textDelta(message), Conversation.FinishedPart.make({ reason: "failed" })]
    ]
  })

export const step = (progress: Progress, numbered: NumberedPart): Step =>
  progress.failed ? [progress, []] : advance(progress, numbered)

export const finish = (progress: Progress): ReadonlyArray<Conversation.AnswerPart> =>
  progress.failed ? [] : [Conversation.FinishedPart.make({ reason: "done" })]

export const bodyOf = (parts: ReadonlyArray<AnswerPart>): string =>
  parts
    .flatMap((part) =>
      AnswerPart.match(part, {
        TextDelta: ({ text }) => [text],
        Failed: ({ message }) => [message],
        ToolCallStarted: () => [],
        ToolCallFinished: () => [],
        ViewShown: () => []
      })
    )
    .join("")
    .trim()

export const lastView = (parts: ReadonlyArray<AnswerPart>): Option.Option<ViewTree.View> =>
  Array.findLast(parts, AnswerPart.guards.ViewShown).pipe(Option.map((shown) => shown.view))
