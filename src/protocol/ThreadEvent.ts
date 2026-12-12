import { Schema } from "effect"
import { Device, Initiator } from "./Actor.ts"
import { AppEvent } from "./Apps.ts"
import { ConversationEvent } from "./Conversation.ts"
import { FileEvent } from "./Files.ts"
import { CommandId, Instant, Sequence, ToolCallId, TurnId } from "./Ids.ts"
import { RequestEvent } from "./Requests.ts"
import { RunEvent } from "./Run.ts"
import { ThreadId } from "./ThreadId.ts"
import { ThreadMetaEvent } from "./ThreadMeta.ts"

export const ThreadEventBody = Schema.Union([
  ConversationEvent,
  RunEvent,
  RequestEvent,
  ThreadMetaEvent,
  FileEvent,
  AppEvent
]).pipe(Schema.toTaggedUnion("_tag"))

export type ThreadEventBody = typeof ThreadEventBody.Type

export const ThreadEvent = Schema.TaggedStruct("Event", {
  threadId: ThreadId,
  seq: Sequence,
  at: Instant,
  device: Schema.NullOr(Device),
  initiator: Initiator,
  commandId: Schema.NullOr(CommandId),
  body: ThreadEventBody
})

export type ThreadEvent = typeof ThreadEvent.Type

export const ThreadSignalBody = Schema.Union([
  Schema.TaggedStruct("Status", { phase: Schema.Literals(["requesting", "thinking", "compacting", "working"]) }),
  Schema.TaggedStruct("Retrying", { attempt: Schema.Natural, retryAt: Instant, reason: Schema.String }),
  Schema.TaggedStruct("RateLimited", { resetsAt: Schema.optionalKey(Instant), detail: Schema.String }),
  Schema.TaggedStruct("ToolProgress", {
    toolCallId: ToolCallId,
    elapsedMs: Schema.Natural,
    message: Schema.optionalKey(Schema.String)
  }),
  Schema.TaggedStruct("TaskProgress", { childThreadId: ThreadId, message: Schema.String }),
  Schema.TaggedStruct("ThinkingTokens", { count: Schema.Natural })
]).pipe(Schema.toTaggedUnion("_tag"))

export const ThreadSignal = Schema.TaggedStruct("Signal", {
  threadId: ThreadId,
  at: Instant,
  turnId: Schema.NullOr(TurnId),
  body: ThreadSignalBody
})

export type ThreadSignal = typeof ThreadSignal.Type

export const ThreadStreamItem = Schema.Union([ThreadEvent, ThreadSignal]).pipe(Schema.toTaggedUnion("_tag"))

export type ThreadStreamItem = typeof ThreadStreamItem.Type
