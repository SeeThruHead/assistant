import { Record, Schema } from "effect"
import { dual } from "effect/Function"
import { ClientMessageId, ToolCallId } from "./Ids.ts"
import { UserPart } from "./MessagePart.ts"

export const AppContextUpdated = Schema.TaggedStruct("AppContextUpdated", {
  toolCallId: ToolCallId,
  content: Schema.Array(Schema.Unknown)
})

export const AppEvent = Schema.Union([AppContextUpdated]).pipe(Schema.toTaggedUnion("_tag"))

export type AppEvent = typeof AppEvent.Type

export const AppsState = Schema.Struct({
  modelContext: Schema.Record(ToolCallId, Schema.Array(Schema.Unknown))
})

export type AppsState = typeof AppsState.Type

export const empty: AppsState = { modelContext: {} }

export const apply: {
  (event: AppEvent): (state: AppsState) => AppsState
  (state: AppsState, event: AppEvent): AppsState
} = dual(2, (state: AppsState, event: AppEvent): AppsState =>
  AppEvent.match(event, {
    AppContextUpdated: ({ toolCallId, content }) => ({
      modelContext: Record.set(state.modelContext, toolCallId, content)
    })
  })
)

export const McpAppCall = Schema.Union([
  Schema.TaggedStruct("CallTool", { name: Schema.String, arguments: Schema.Unknown }),
  Schema.TaggedStruct("UpdateModelContext", { content: Schema.Array(Schema.Unknown) }),
  Schema.TaggedStruct("SendMessage", { messageId: ClientMessageId, parts: Schema.NonEmptyArray(UserPart) })
]).pipe(Schema.toTaggedUnion("_tag"))

export const McpAppResult = Schema.Union([
  Schema.TaggedStruct("ToolResult", { result: Schema.Unknown, isError: Schema.Boolean }),
  Schema.TaggedStruct("Accepted", {})
]).pipe(Schema.toTaggedUnion("_tag"))

export const ResourceContents = Schema.Struct({
  contents: Schema.Array(
    Schema.Struct({
      uri: Schema.String,
      mimeType: Schema.optionalKey(Schema.String),
      text: Schema.optionalKey(Schema.String),
      blob: Schema.optionalKey(Schema.String),
      meta: Schema.optionalKey(Schema.Record(Schema.String, Schema.Unknown))
    })
  )
})
