import { Schema } from "effect"
import { SessionId } from "../conversation/Conversation.ts"

export const TranscriptUuid = Schema.NonEmptyString.pipe(Schema.brand("TranscriptUuid"))
export type TranscriptUuid = typeof TranscriptUuid.Type

export const Anchor = Schema.Struct({
  session: SessionId,
  entry: TranscriptUuid
})

export type Anchor = typeof Anchor.Type
