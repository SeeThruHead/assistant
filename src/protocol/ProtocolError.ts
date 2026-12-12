import { Schema } from "effect"
import { FileId, GrantId, MessageId, RequestId, Sequence, TurnId } from "./Ids.ts"
import { RequestStatus } from "./Requests.ts"
import { GhostThreadId, ThreadId } from "./ThreadId.ts"

type Brand = { readonly brand: unique symbol }

const identifier = <const Name extends string>(name: Name) => `@chat-primitives/protocol/${name}` as const

export class ThreadNotFound extends Schema.TaggedError<ThreadNotFound, Brand>(identifier("ThreadNotFound"))(
  "ThreadNotFound",
  { threadId: ThreadId }
) {}

export class ThreadIsGhost extends Schema.TaggedError<ThreadIsGhost, Brand>(identifier("ThreadIsGhost"))(
  "ThreadIsGhost",
  { threadId: GhostThreadId }
) {}

export class ThreadExists extends Schema.TaggedError<ThreadExists, Brand>(identifier("ThreadExists"))("ThreadExists", {
  threadId: ThreadId
}) {}

export class CursorExpired extends Schema.TaggedError<CursorExpired, Brand>(identifier("CursorExpired"))(
  "CursorExpired",
  { threadId: ThreadId, head: Schema.NullOr(Sequence) }
) {}

export class ListCursorExpired extends Schema.TaggedError<ListCursorExpired, Brand>(identifier("ListCursorExpired"))(
  "ListCursorExpired",
  {}
) {}

export class SendRejected extends Schema.TaggedError<SendRejected, Brand>(identifier("SendRejected"))("SendRejected", {
  reason: Schema.Literals([
    "thread-closed",
    "parent-not-found",
    "turn-in-progress",
    "invalid-parts",
    "limit-reached",
    "unauthorized"
  ]),
  detail: Schema.optionalKey(Schema.String)
}) {}

export class MessageNotFound extends Schema.TaggedError<MessageNotFound, Brand>(identifier("MessageNotFound"))(
  "MessageNotFound",
  { messageId: MessageId }
) {}

export class TurnInProgress extends Schema.TaggedError<TurnInProgress, Brand>(identifier("TurnInProgress"))(
  "TurnInProgress",
  { turnId: TurnId }
) {}

export class QueueItemStarted extends Schema.TaggedError<QueueItemStarted, Brand>(identifier("QueueItemStarted"))(
  "QueueItemStarted",
  { id: MessageId }
) {}

export class QueueItemNotFound extends Schema.TaggedError<QueueItemNotFound, Brand>(identifier("QueueItemNotFound"))(
  "QueueItemNotFound",
  { id: MessageId }
) {}

export class RequestClosed extends Schema.TaggedError<RequestClosed, Brand>(identifier("RequestClosed"))(
  "RequestClosed",
  { requestId: RequestId, status: RequestStatus }
) {}

export class RequestMismatch extends Schema.TaggedError<RequestMismatch, Brand>(identifier("RequestMismatch"))(
  "RequestMismatch",
  { requestId: RequestId, expected: Schema.String }
) {}

export class NotAllowedToRespond extends Schema.TaggedError<NotAllowedToRespond, Brand>(
  identifier("NotAllowedToRespond")
)("NotAllowedToRespond", {
  requestId: RequestId,
  reason: Schema.Literals(["requester", "channel", "not-a-member"])
}) {}

export class UploadRejected extends Schema.TaggedError<UploadRejected, Brand>(identifier("UploadRejected"))(
  "UploadRejected",
  {
    reason: Schema.Literals(["too-large", "type-not-allowed", "offset-mismatch", "checksum-mismatch", "unknown-upload"])
  }
) {}

export class FileNotFound extends Schema.TaggedError<FileNotFound, Brand>(identifier("FileNotFound"))("FileNotFound", {
  fileId: FileId
}) {}

export class McpAppRefused extends Schema.TaggedError<McpAppRefused, Brand>(identifier("McpAppRefused"))(
  "McpAppRefused",
  {
    reason: Schema.Literals([
      "denied",
      "not-visible-to-app",
      "unknown-tool-call",
      "definition-changed",
      "server-unavailable",
      "failed"
    ]),
    detail: Schema.optionalKey(Schema.String)
  }
) {}

export class GrantNotFound extends Schema.TaggedError<GrantNotFound, Brand>(identifier("GrantNotFound"))(
  "GrantNotFound",
  { grantId: GrantId }
) {}

export class ImportRejected extends Schema.TaggedError<ImportRejected, Brand>(identifier("ImportRejected"))(
  "ImportRejected",
  {
    reason: Schema.Literals(["unknown-format", "corrupt", "too-large"]),
    detail: Schema.optionalKey(Schema.String)
  }
) {}
