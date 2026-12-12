import { Schema } from "effect"
import { Cost } from "./Cost.ts"
import { CompareGroupId, Instant, ListCursor, MessageId, Sequence, ShareId, UserId } from "./Ids.ts"
import { Processing } from "./Processing.ts"
import { PersistentThreadId } from "./ThreadId.ts"
import { ForkOrigin, Retention, Share, ThreadSettings } from "./ThreadMeta.ts"
import { Usage } from "./Usage.ts"

export const RunStatusTag = Schema.Literals([
  "Idle",
  "Running",
  "AwaitingInput",
  "Interrupted",
  "Failed",
  "LimitReached",
  "RouteRefused"
])

export const ArchiveState = Schema.Union([
  Schema.TaggedStruct("Active", {}),
  Schema.TaggedStruct("Archived", {}),
  Schema.TaggedStruct("Snoozed", { until: Instant })
]).pipe(Schema.toTaggedUnion("_tag"))

export const ThreadSummary = Schema.Struct({
  id: PersistentThreadId,
  title: Schema.String,
  group: Schema.Array(Schema.String),
  tags: Schema.Array(Schema.String),
  pinned: Schema.Boolean,
  archived: ArchiveState,
  createdAt: Instant,
  lastActivityAt: Instant,
  head: Schema.NullOr(Sequence),
  readThrough: Schema.NullOr(Sequence),
  runStatus: RunStatusTag,
  needsYou: Schema.Natural,
  lastReply: Schema.optionalKey(Schema.String),
  forkedFrom: Schema.NullOr(ForkOrigin),
  compareGroup: Schema.NullOr(CompareGroupId),
  processing: Schema.NullOr(Processing),
  retention: Retention,
  shares: Schema.Array(Share),
  usage: Usage,
  cost: Schema.Array(Cost),
  responsible: Schema.NullOr(UserId)
})

export type ThreadSummary = typeof ThreadSummary.Type

export const isUnread = (summary: Pick<ThreadSummary, "head" | "readThrough">): boolean =>
  summary.head !== null && (summary.readThrough === null || summary.readThrough < summary.head)

export const ThreadListItem = Schema.Union([
  Schema.TaggedStruct("ThreadUpserted", { cursor: ListCursor, summary: ThreadSummary }),
  Schema.TaggedStruct("ThreadRemoved", { cursor: ListCursor, threadId: PersistentThreadId })
]).pipe(Schema.toTaggedUnion("_tag"))

export const ListFilter = Schema.Struct({
  group: Schema.optionalKey(Schema.Array(Schema.String)),
  tags: Schema.optionalKey(Schema.Array(Schema.String)),
  archived: Schema.optionalKey(Schema.Boolean),
  needsYou: Schema.optionalKey(Schema.Boolean)
})

export const ThreadAction = Schema.Union([
  Schema.TaggedStruct("Rename", { title: Schema.String }),
  Schema.TaggedStruct("SetSettings", { settings: ThreadSettings }),
  Schema.TaggedStruct("SetRetention", { retention: Retention }),
  Schema.TaggedStruct("Share", { expiresAt: Schema.NullOr(Instant) }),
  Schema.TaggedStruct("RevokeShare", { shareId: ShareId }),
  Schema.TaggedStruct("Delete", {})
]).pipe(Schema.toTaggedUnion("_tag"))

export type ThreadAction = typeof ThreadAction.Type

export const ThreadActionResult = Schema.Union([
  Schema.TaggedStruct("Done", {}),
  Schema.TaggedStruct("Shared", { share: Share, url: Schema.String })
]).pipe(Schema.toTaggedUnion("_tag"))

export const ListAction = Schema.Union([
  Schema.TaggedStruct("Pin", { pinned: Schema.Boolean }),
  Schema.TaggedStruct("Archive", { until: Schema.NullOr(Instant) }),
  Schema.TaggedStruct("Unarchive", {}),
  Schema.TaggedStruct("SetTags", { tags: Schema.Array(Schema.String) }),
  Schema.TaggedStruct("Move", { group: Schema.Array(Schema.String) })
]).pipe(Schema.toTaggedUnion("_tag"))

export const SearchHit = Schema.Struct({
  cursor: ListCursor,
  threadId: PersistentThreadId,
  messageId: MessageId,
  snippet: Schema.String,
  highlights: Schema.Array(Schema.Struct({ start: Schema.Natural, end: Schema.Natural })),
  at: Instant
})

export const SearchFilter = Schema.Struct({
  group: Schema.optionalKey(Schema.Array(Schema.String)),
  tags: Schema.optionalKey(Schema.Array(Schema.String)),
  author: Schema.optionalKey(Schema.Literals(["person", "agent"])),
  from: Schema.optionalKey(Instant),
  to: Schema.optionalKey(Instant)
})

export const ArchiveFormat = Schema.Literals(["chat-primitives@1", "chatgpt", "claude"])

export const ImportProgress = Schema.Union([
  Schema.TaggedStruct("Progress", { done: Schema.Natural, total: Schema.Natural }),
  Schema.TaggedStruct("Imported", { threadIds: Schema.Array(PersistentThreadId) })
]).pipe(Schema.toTaggedUnion("_tag"))
