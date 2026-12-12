import { Schema } from "effect"
import { SessionId } from "../conversation/Conversation.ts"

const Uuid = Schema.TemplateLiteral([
  Schema.String,
  "-",
  Schema.String,
  "-",
  Schema.String,
  "-",
  Schema.String,
  "-",
  Schema.String
]).check(Schema.isUUID())

export const ThreadId = Schema.NonEmptyString.pipe(Schema.brand("ThreadId"))
export type ThreadId = typeof ThreadId.Type

export const MessageId = Uuid.pipe(Schema.brand("MessageId"))
export type MessageId = typeof MessageId.Type

export const TranscriptUuid = Schema.NonEmptyString.pipe(Schema.brand("TranscriptUuid"))
export type TranscriptUuid = typeof TranscriptUuid.Type

export const Anchor = Schema.Struct({
  session: SessionId,
  entry: TranscriptUuid
})

export type Anchor = typeof Anchor.Type
