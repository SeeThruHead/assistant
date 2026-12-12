import { Schema } from "effect"
import { AgentId, Instant, MessageId, ToolCallId, TurnId, UserId } from "./Ids.ts"
import { MessagePart } from "./MessagePart.ts"
import { Processing } from "./Processing.ts"
import { Usage } from "./Usage.ts"

export const Author = Schema.Union([
  Schema.TaggedStruct("Person", { userId: UserId, name: Schema.optionalKey(Schema.String) }),
  Schema.TaggedStruct("Agent", {
    agentId: AgentId,
    name: Schema.optionalKey(Schema.String),
    onBehalfOf: Schema.optionalKey(UserId)
  }),
  Schema.TaggedStruct("App", { toolCallId: ToolCallId, serverName: Schema.String }),
  Schema.TaggedStruct("System", {})
]).pipe(Schema.toTaggedUnion("_tag"))

export type Author = typeof Author.Type

export const ProducedBy = Schema.Struct({ model: Schema.String, route: Processing })

export const Message = Schema.Struct({
  id: MessageId,
  parentId: Schema.NullOr(MessageId),
  turnId: Schema.NullOr(TurnId),
  author: Author,
  parts: Schema.Array(MessagePart),
  createdAt: Instant,
  aborted: Schema.Boolean,
  lang: Schema.optionalKey(Schema.String),
  producedBy: Schema.optionalKey(ProducedBy),
  usage: Schema.optionalKey(Usage)
})

export type Message = typeof Message.Type
