import { Schema } from "effect"
import { ClusterSchema, Entity } from "effect/cluster"
import { Rpc, RpcGroup } from "effect/rpc"
import { Actor, Device } from "./Actor.ts"
import { McpAppCall, McpAppResult, ResourceContents } from "./Apps.ts"
import {
  ClientMessageId,
  CommandId,
  CompareGroupId,
  FileId,
  GrantId,
  Instant,
  ListCursor,
  MessageId,
  RequestId,
  Sequence,
  ToolCallId,
  TurnId
} from "./Ids.ts"
import { FileRef, QuoteRange, UserPart } from "./MessagePart.ts"
import {
  CursorExpired,
  FileNotFound,
  GrantNotFound,
  ImportRejected,
  ListCursorExpired,
  McpAppRefused,
  MessageNotFound,
  NotAllowedToRespond,
  QueueItemNotFound,
  QueueItemStarted,
  RequestClosed,
  RequestMismatch,
  SendRejected,
  ThreadExists,
  ThreadIsGhost,
  ThreadNotFound,
  TurnInProgress,
  UploadRejected
} from "./ProtocolError.ts"
import { Grant, GrantScope } from "./Grants.ts"
import { RequestResponse } from "./Requests.ts"
import { Preflight, ServerInfo } from "./ServerInfo.ts"
import { SettingsDescriptor, SettingsValues } from "./Settings.ts"
import { ThreadStreamItem } from "./ThreadEvent.ts"
import { PersistentThreadId, ThreadId } from "./ThreadId.ts"
import {
  ArchiveFormat,
  ImportProgress,
  ListAction,
  ListFilter,
  SearchFilter,
  SearchHit,
  ThreadAction,
  ThreadActionResult,
  ThreadListItem
} from "./ThreadList.ts"
import { ThreadSettings } from "./ThreadMeta.ts"
import { ThreadSnapshot } from "./ThreadState.ts"

const command = { commandId: CommandId, threadId: ThreadId }

const byCommand = ({ commandId }: { readonly commandId: CommandId }): string => commandId

export const TurnDisposition = Schema.Union([
  Schema.TaggedStruct("Started", { turnId: TurnId }),
  Schema.TaggedStruct("Queued", { position: Schema.Natural }),
  Schema.TaggedStruct("Steered", { turnId: TurnId })
]).pipe(Schema.toTaggedUnion("_tag"))

export const TurnAccepted = Schema.Struct({ messageId: MessageId, disposition: TurnDisposition })

export type TurnAccepted = typeof TurnAccepted.Type

export const SendMode = Schema.Literals(["queue", "steer"])

export const SendTurn = Schema.Struct({
  ...command,
  messageId: ClientMessageId,
  parentId: Schema.optionalKey(MessageId),
  parts: Schema.NonEmptyArray(UserPart),
  mode: SendMode,
  settings: SettingsValues,
  redactedBy: Schema.optionalKey(Schema.Literal("composer"))
})

export type SendTurn = typeof SendTurn.Type

export const QueueEdit = Schema.Union([
  Schema.TaggedStruct("Remove", { id: MessageId }),
  Schema.TaggedStruct("Replace", { id: MessageId, parts: Schema.NonEmptyArray(UserPart) }),
  Schema.TaggedStruct("Move", { id: MessageId, toIndex: Schema.Natural }),
  Schema.TaggedStruct("SendNow", { id: MessageId })
]).pipe(Schema.toTaggedUnion("_tag"))

export type QueueEdit = typeof QueueEdit.Type

export const StopQueue = Schema.Literals(["hold", "clear", "continue"])

export const StopCascade = Schema.Literals(["children", "none"])

export class ThreadCommands extends RpcGroup.make(
  Rpc.make("createThread", {
    payload: {
      ...command,
      compareGroup: Schema.optionalKey(CompareGroupId),
      settings: Schema.optionalKey(ThreadSettings)
    },
    error: ThreadExists,
    primaryKey: byCommand
  }),
  Rpc.make("threadAction", {
    payload: { ...command, action: ThreadAction },
    success: ThreadActionResult,
    error: Schema.Union([ThreadNotFound, ThreadIsGhost]),
    primaryKey: byCommand
  }),
  Rpc.make("selectBranch", {
    payload: { ...command, leafId: MessageId },
    error: Schema.Union([ThreadNotFound, ThreadIsGhost, MessageNotFound, TurnInProgress]),
    primaryKey: byCommand
  }),
  Rpc.make("fork", {
    payload: {
      ...command,
      atMessageId: MessageId,
      newThreadId: PersistentThreadId,
      quote: Schema.optionalKey(QuoteRange)
    },
    success: PersistentThreadId,
    error: Schema.Union([ThreadNotFound, ThreadIsGhost, MessageNotFound, ThreadExists]),
    primaryKey: byCommand
  }),
  Rpc.make("send", {
    payload: SendTurn.fields,
    success: TurnAccepted,
    error: Schema.Union([ThreadNotFound, ThreadIsGhost, SendRejected]),
    primaryKey: byCommand
  }),
  Rpc.make("regenerate", {
    payload: { ...command, messageId: MessageId, settings: SettingsValues },
    success: TurnAccepted,
    error: Schema.Union([ThreadNotFound, ThreadIsGhost, MessageNotFound, TurnInProgress]),
    primaryKey: byCommand
  }),
  Rpc.make("stop", {
    payload: { ...command, queue: StopQueue, cascade: Schema.optionalKey(StopCascade) },
    error: ThreadNotFound,
    primaryKey: byCommand
  }),
  Rpc.make("resumeQueue", { payload: command, error: ThreadNotFound, primaryKey: byCommand }),
  Rpc.make("editQueue", {
    payload: { ...command, edit: QueueEdit },
    error: Schema.Union([ThreadNotFound, QueueItemStarted, QueueItemNotFound]),
    primaryKey: byCommand
  }),
  Rpc.make("respond", {
    payload: { ...command, requestId: RequestId, response: RequestResponse, by: Actor },
    error: Schema.Union([ThreadNotFound, RequestClosed, RequestMismatch, NotAllowedToRespond]),
    primaryKey: byCommand
  }),
  Rpc.make("provideSecret", {
    payload: { ...command, requestId: RequestId, value: Schema.Redacted(Schema.String), by: Actor },
    error: Schema.Union([ThreadNotFound, RequestClosed, RequestMismatch, NotAllowedToRespond]),
    primaryKey: byCommand
  }).annotate(ClusterSchema.Persisted, false),
  Rpc.make("mcpAppCall", {
    payload: { ...command, toolCallId: ToolCallId, call: McpAppCall },
    success: McpAppResult,
    error: Schema.Union([ThreadNotFound, McpAppRefused]),
    primaryKey: byCommand
  })
) {}

export const PersistedThreadCommands = ThreadCommands.annotateRpcs(ClusterSchema.Persisted, true)

export const ThreadEntity = Entity.fromRpcGroup("Thread", PersistedThreadCommands)

export const GhostThreadEntity = Entity.fromRpcGroup("GhostThread", ThreadCommands)

export class ThreadQueries extends RpcGroup.make(
  Rpc.make("subscribe", {
    payload: { threadId: ThreadId, after: Schema.optionalKey(Sequence) },
    success: ThreadStreamItem,
    error: Schema.Union([ThreadNotFound, CursorExpired]),
    stream: true
  }),
  Rpc.make("snapshot", { payload: { threadId: ThreadId }, success: ThreadSnapshot, error: ThreadNotFound }),
  Rpc.make("preflight", {
    payload: {
      threadId: ThreadId,
      parentId: Schema.optionalKey(MessageId),
      parts: Schema.Array(UserPart),
      mode: SendMode,
      settings: SettingsValues
    },
    success: Preflight,
    error: ThreadNotFound
  }),
  Rpc.make("readResource", {
    payload: { threadId: ThreadId, toolCallId: ToolCallId, uri: Schema.String },
    success: ResourceContents,
    error: Schema.Union([ThreadNotFound, McpAppRefused])
  })
) {}

export class ThreadListCommands extends RpcGroup.make(
  Rpc.make("listAction", {
    payload: { commandId: CommandId, threadId: PersistentThreadId, action: ListAction },
    error: ThreadNotFound,
    primaryKey: byCommand
  }),
  Rpc.make("markRead", {
    payload: { commandId: CommandId, threadId: PersistentThreadId, through: Schema.NullOr(Sequence) },
    error: ThreadNotFound,
    primaryKey: byCommand
  }),
  Rpc.make("importArchive", {
    payload: { commandId: CommandId, fileId: FileId, format: ArchiveFormat },
    success: ImportProgress,
    error: Schema.Union([FileNotFound, ImportRejected]),
    stream: true
  })
) {}

export class ThreadListQueries extends RpcGroup.make(
  Rpc.make("listThreads", {
    payload: { after: Schema.optionalKey(ListCursor), filter: Schema.optionalKey(ListFilter) },
    success: ThreadListItem,
    error: ListCursorExpired,
    stream: true
  }),
  Rpc.make("search", {
    payload: {
      query: Schema.NonEmptyString,
      filter: Schema.optionalKey(SearchFilter),
      after: Schema.optionalKey(ListCursor),
      limit: Schema.Natural
    },
    success: SearchHit,
    error: ListCursorExpired,
    stream: true
  })
) {}

export class FileCommands extends RpcGroup.make(
  Rpc.make("beginUpload", {
    payload: {
      commandId: CommandId,
      threadId: ThreadId,
      name: Schema.String,
      mediaType: Schema.String,
      size: Schema.Natural
    },
    success: Schema.Struct({ fileId: FileId, chunkSize: Schema.Natural, received: Schema.Natural }),
    error: Schema.Union([ThreadNotFound, UploadRejected]),
    primaryKey: byCommand
  }),
  Rpc.make("uploadChunk", {
    payload: { fileId: FileId, offset: Schema.Natural, bytes: Schema.Uint8Array },
    success: Schema.Struct({ received: Schema.Natural }),
    error: UploadRejected
  }),
  Rpc.make("completeUpload", {
    payload: { fileId: FileId, sha256: Schema.String },
    success: FileRef,
    error: UploadRejected
  })
) {}

export class FileQueries extends RpcGroup.make(
  Rpc.make("fileAccess", {
    payload: { fileId: FileId },
    success: Schema.Struct({ url: Schema.String, expiresAt: Instant }),
    error: FileNotFound
  })
) {}

export class GrantCommands extends RpcGroup.make(
  Rpc.make("revokeGrant", {
    payload: { commandId: CommandId, grantId: GrantId },
    error: GrantNotFound,
    primaryKey: byCommand
  })
) {}

export class GrantQueries extends RpcGroup.make(
  Rpc.make("listGrants", { payload: { scope: Schema.optionalKey(GrantScope) }, success: Grant, stream: true })
) {}

export class ServerQueries extends RpcGroup.make(
  Rpc.make("serverInfo", { success: ServerInfo }),
  Rpc.make("settingsDescriptor", {
    payload: { threadId: Schema.optionalKey(ThreadId) },
    success: SettingsDescriptor
  })
) {}

export class PresenceRpcs extends RpcGroup.make(
  Rpc.make("present", {
    payload: { device: Device, threadId: Schema.NullOr(ThreadId), visible: Schema.Boolean },
    stream: true
  })
) {}

export const ChatRpcs = ThreadCommands.merge(
  ThreadQueries,
  ThreadListCommands,
  ThreadListQueries,
  FileCommands,
  FileQueries,
  GrantCommands,
  GrantQueries,
  ServerQueries,
  PresenceRpcs
)
