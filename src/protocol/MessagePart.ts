import { Schema } from "effect"
import { FileId, MessageId, ToolCallId, ViewId } from "./Ids.ts"
import { ThreadId } from "./ThreadId.ts"

export const Presentation = Schema.Literals(["shell", "edit", "read", "search", "fetch", "app", "agent", "generic"])

export const ToolIdentity = Schema.Struct({
  name: Schema.NonEmptyString,
  server: Schema.optionalKey(Schema.NonEmptyString),
  via: Schema.optionalKey(Schema.Struct({ server: Schema.NonEmptyString, name: Schema.NonEmptyString })),
  presentation: Presentation
})

export type ToolIdentity = typeof ToolIdentity.Type

export const ToolStatus = Schema.Union([
  Schema.TaggedStruct("Succeeded", { result: Schema.Unknown }),
  Schema.TaggedStruct("Failed", { error: Schema.Unknown }),
  Schema.TaggedStruct("Denied", { message: Schema.optionalKey(Schema.String) }),
  Schema.TaggedStruct("Interrupted", {})
]).pipe(Schema.toTaggedUnion("_tag"))

export const TextPart = Schema.Struct({ type: Schema.Literal("text"), text: Schema.String })

export const ReasoningPart = Schema.Struct({
  type: Schema.Literal("reasoning"),
  text: Schema.String,
  redacted: Schema.Boolean
})

export const ToolPart = Schema.Struct({
  type: Schema.Literal("tool"),
  toolCallId: ToolCallId,
  tool: ToolIdentity,
  params: Schema.Unknown,
  status: ToolStatus
})

export const UrlSourcePart = Schema.Struct({
  type: Schema.Literal("url-source"),
  id: Schema.NonEmptyString,
  url: Schema.String,
  title: Schema.String
})

export const DocumentSourcePart = Schema.Struct({
  type: Schema.Literal("document-source"),
  id: Schema.NonEmptyString,
  title: Schema.String,
  mediaType: Schema.String,
  fileName: Schema.optionalKey(Schema.String)
})

export const FileRef = Schema.Struct({
  type: Schema.Literal("file-ref"),
  fileId: FileId,
  mediaType: Schema.String,
  name: Schema.optionalKey(Schema.String),
  size: Schema.optionalKey(Schema.Natural),
  alt: Schema.optionalKey(Schema.String)
})

export const ViewPart = Schema.Struct({
  type: Schema.Literal("view"),
  viewId: ViewId,
  format: Schema.NonEmptyString,
  view: Schema.Unknown
})

export const McpAppPart = Schema.Struct({
  type: Schema.Literal("mcp-app"),
  toolCallId: ToolCallId,
  serverName: Schema.String,
  toolName: Schema.String,
  resourceUri: Schema.String.check(Schema.isPattern(/^ui:\/\//)),
  visibility: Schema.Array(Schema.Literals(["model", "app"]))
})

export const TodoPart = Schema.Struct({
  type: Schema.Literal("todo"),
  listId: Schema.String,
  items: Schema.Array(
    Schema.Struct({
      id: Schema.String,
      text: Schema.String,
      status: Schema.Literals(["pending", "in_progress", "completed"]),
      owner: Schema.optionalKey(Schema.String),
      blockedBy: Schema.optionalKey(Schema.Array(Schema.String))
    })
  )
})

export const SubagentPart = Schema.Struct({
  type: Schema.Literal("subagent"),
  childThreadId: ThreadId,
  toolCallId: Schema.optionalKey(ToolCallId),
  title: Schema.String,
  relation: Schema.Literals(["child", "peer"])
})

export const NoticeAction = Schema.Union([
  Schema.TaggedStruct("Regenerate", {}),
  Schema.TaggedStruct("Continue", {}),
  Schema.TaggedStruct("OpenUrl", { url: Schema.String })
]).pipe(Schema.toTaggedUnion("_tag"))

export const NoticePart = Schema.Struct({
  type: Schema.Literal("notice"),
  kind: Schema.Literals(["info", "warning", "error", "compaction", "permission-denied", "model-fallback", "usage"]),
  text: Schema.String,
  action: Schema.optionalKey(NoticeAction)
})

export const SuggestionsPart = Schema.Struct({
  type: Schema.Literal("suggestions"),
  items: Schema.Array(Schema.Struct({ label: Schema.String, prompt: Schema.String }))
})

export const CitationPart = Schema.Struct({
  type: Schema.Literal("citation"),
  sourceId: Schema.NonEmptyString,
  textPartIndex: Schema.Natural,
  start: Schema.Natural,
  end: Schema.Natural
})

export const QuoteRange = Schema.Struct({
  messageId: MessageId,
  partIndex: Schema.Natural,
  start: Schema.Natural,
  end: Schema.Natural
})

export const QuotePart = Schema.Struct({
  type: Schema.Literal("quote"),
  text: Schema.String,
  source: Schema.optionalKey(QuoteRange)
})

export const MessagePart = Schema.Union([
  TextPart,
  ReasoningPart,
  ToolPart,
  UrlSourcePart,
  DocumentSourcePart,
  FileRef,
  ViewPart,
  McpAppPart,
  TodoPart,
  SubagentPart,
  NoticePart,
  SuggestionsPart,
  CitationPart,
  QuotePart
]).pipe(Schema.toTaggedUnion("type"))

export type MessagePart = typeof MessagePart.Type

export const UserPart = Schema.Union([TextPart, FileRef, QuotePart]).pipe(Schema.toTaggedUnion("type"))

export type UserPart = typeof UserPart.Type
