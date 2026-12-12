import { Schema } from "effect"

export const MessageId = Schema.NonEmptyString.pipe(Schema.brand("MessageId"))

export type MessageId = typeof MessageId.Type

export const ClientMessageId = Schema.String.check(Schema.isUUID()).pipe(Schema.brand("MessageId"))

export const TurnId = Schema.NonEmptyString.pipe(Schema.brand("TurnId"))

export type TurnId = typeof TurnId.Type

export const RequestId = Schema.NonEmptyString.pipe(Schema.brand("RequestId"))

export type RequestId = typeof RequestId.Type

export const FileId = Schema.NonEmptyString.pipe(Schema.brand("FileId"))

export type FileId = typeof FileId.Type

export const ViewId = Schema.NonEmptyString.pipe(Schema.brand("ViewId"))

export const ChoiceId = Schema.NonEmptyString.pipe(Schema.brand("ChoiceId"))

export const ToolCallId = Schema.NonEmptyString.pipe(Schema.brand("ToolCallId"))

export type ToolCallId = typeof ToolCallId.Type

export const GrantId = Schema.NonEmptyString.pipe(Schema.brand("GrantId"))

export const ShareId = Schema.NonEmptyString.pipe(Schema.brand("ShareId"))

export const CompareGroupId = Schema.String.check(Schema.isUUID()).pipe(Schema.brand("CompareGroupId"))

export const UserId = Schema.NonEmptyString.pipe(Schema.brand("UserId"))

export const AgentId = Schema.NonEmptyString.pipe(Schema.brand("AgentId"))

export const CommandId = Schema.String.check(Schema.isUUID()).pipe(Schema.brand("CommandId"))

export type CommandId = typeof CommandId.Type

export const Sequence = Schema.Natural.pipe(Schema.brand("Sequence"))

export type Sequence = typeof Sequence.Type

export const ListCursor = Schema.NonEmptyString.pipe(Schema.brand("ListCursor"))

export const Instant = Schema.DateTimeUtcFromMillis
