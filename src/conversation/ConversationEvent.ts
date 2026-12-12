import { Schema } from "effect"
import { AnswerPart } from "../answer/AnswerPart.ts"
import { SessionId, Turn, TurnId } from "./Conversation.ts"

export const ConversationEvent = Schema.TaggedUnion({
  TurnAsked: { turn: Turn },
  SessionStarted: { sessionId: SessionId },
  PartAnswered: { turnId: TurnId, part: AnswerPart },
  TurnEnded: { turnId: TurnId }
})

export type ConversationEvent = typeof ConversationEvent.Type

export const ConversationEventJson = Schema.fromJsonString(Schema.toCodecJson(ConversationEvent))
