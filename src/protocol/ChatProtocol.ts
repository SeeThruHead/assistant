import { Match, Schema } from "effect"
import { Response } from "effect/ai"

const GhostPattern = /^ghost_[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/

export const GhostThreadId = Schema.String.check(Schema.isPattern(GhostPattern)).pipe(Schema.brand("GhostThreadId"))
export type GhostThreadId = typeof GhostThreadId.Type

export const PersistentThreadId = Schema.NonEmptyString.check(
  Schema.makeFilter((id: string) => !id.startsWith("ghost_") || "a persistent thread id must not start with ghost_")
).pipe(Schema.brand("PersistentThreadId"))
export type PersistentThreadId = typeof PersistentThreadId.Type

const isGhostThreadId = Schema.is(GhostThreadId)

const threadIdKind = (id: GhostThreadId | PersistentThreadId): "ghost" | "persistent" =>
  Match.value(id).pipe(
    Match.when(isGhostThreadId, () => "ghost" as const),
    Match.orElse(() => "persistent" as const)
  )

export const ThreadId = Object.assign(Schema.Union([GhostThreadId, PersistentThreadId]), { kind: threadIdKind })
export type ThreadId = typeof ThreadId.Type

export const MessageId = Schema.NonEmptyString.pipe(Schema.brand("MessageId"))
export type MessageId = typeof MessageId.Type

export const ClientMessageId = Schema.String.check(Schema.isUUID()).pipe(Schema.brand("MessageId"))
export type ClientMessageId = typeof ClientMessageId.Type

export const TurnId = Schema.NonEmptyString.pipe(Schema.brand("TurnId"))
export type TurnId = typeof TurnId.Type

export const RequestId = Schema.NonEmptyString.pipe(Schema.brand("RequestId"))
export type RequestId = typeof RequestId.Type

export const FileId = Schema.NonEmptyString.pipe(Schema.brand("FileId"))
export const ViewId = Schema.NonEmptyString.pipe(Schema.brand("ViewId"))

export const ChoiceId = Schema.NonEmptyString.pipe(Schema.brand("ChoiceId"))
export type ChoiceId = typeof ChoiceId.Type

export const ToolCallId = Schema.NonEmptyString.pipe(Schema.brand("ToolCallId"))
export type ToolCallId = typeof ToolCallId.Type

export const GrantId = Schema.NonEmptyString.pipe(Schema.brand("GrantId"))
export type GrantId = typeof GrantId.Type

export const ShareId = Schema.NonEmptyString.pipe(Schema.brand("ShareId"))
export const CompareGroupId = Schema.String.check(Schema.isUUID()).pipe(Schema.brand("CompareGroupId"))

export const UserId = Schema.NonEmptyString.pipe(Schema.brand("UserId"))
export type UserId = typeof UserId.Type

export const AgentId = Schema.NonEmptyString.pipe(Schema.brand("AgentId"))
export type AgentId = typeof AgentId.Type

export const CommandId = Schema.String.check(Schema.isUUID()).pipe(Schema.brand("CommandId"))
export type CommandId = typeof CommandId.Type

export const Sequence = Schema.Natural.pipe(Schema.brand("Sequence"))
export type Sequence = typeof Sequence.Type

export const Instant = Schema.DateTimeUtcFromMillis

export const Device = Schema.Literals(["web", "phone", "desktop", "wearable", "other"])
export type Device = typeof Device.Type

export const Initiator = Schema.Union([
  Schema.TaggedStruct("Person", { userId: UserId }),
  Schema.TaggedStruct("Agent", { agentId: AgentId }),
  Schema.TaggedStruct("App", { toolCallId: ToolCallId, serverName: Schema.String }),
  Schema.TaggedStruct("Schedule", { scheduleId: Schema.String }),
  Schema.TaggedStruct("Trigger", { triggerId: Schema.String }),
  Schema.TaggedStruct("Import", { source: Schema.Literals(["archive", "chatgpt", "claude"]) }),
  Schema.TaggedStruct("System", {})
])
export type Initiator = typeof Initiator.Type

export const Channel = Schema.Literals(["screen", "voice"])
export type Channel = typeof Channel.Type

export const Actor = Schema.Struct({
  initiator: Initiator,
  device: Schema.NullOr(Device),
  channel: Channel
})
export type Actor = typeof Actor.Type

export const ProviderRetention = Schema.Union([
  Schema.TaggedStruct("None", {}),
  Schema.TaggedStruct("Days", { days: Schema.Natural }),
  Schema.TaggedStruct("Unknown", {})
])

export const Processing = Schema.Union([
  Schema.TaggedStruct("Device", {}),
  Schema.TaggedStruct("SelfHosted", { host: Schema.String }),
  Schema.TaggedStruct("Provider", { name: Schema.String, retention: ProviderRetention, trainsOnData: Schema.Boolean })
])

export const PrivacyFloor = Schema.Literals(["device", "self-hosted", "provider-no-retention", "provider-no-training", "any"])

export const Usage = Schema.Struct({
  inputTokens: Schema.Natural,
  outputTokens: Schema.Natural,
  cacheReadTokens: Schema.Natural,
  cacheWriteTokens: Schema.Natural
})
export type Usage = typeof Usage.Type

export const Cost = Schema.Struct({
  amount: Schema.Finite.check(Schema.isGreaterThanOrEqualTo(0)),
  currency: Schema.String.check(Schema.isPattern(/^[A-Z]{3}$/)),
  estimated: Schema.Boolean
})
export type Cost = typeof Cost.Type

export const SettingsValues = Schema.Record(
  Schema.String,
  Schema.Union([Schema.String, Schema.Boolean, Schema.Finite, Schema.Array(Schema.String)])
)
export type SettingsValues = typeof SettingsValues.Type

export const Choice = Schema.Struct({
  id: ChoiceId,
  label: Schema.String,
  description: Schema.optionalKey(Schema.String),
  meta: Schema.optionalKey(Schema.Record(Schema.String, Schema.String))
})
export type Choice = typeof Choice.Type

export const Presentation = Schema.Literals(["shell", "edit", "read", "search", "fetch", "app", "agent", "generic"])
export type Presentation = typeof Presentation.Type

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
])
export type ToolStatus = typeof ToolStatus.Type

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
  items: Schema.Array(Schema.Struct({
    id: Schema.String,
    text: Schema.String,
    status: Schema.Literals(["pending", "in_progress", "completed"]),
    owner: Schema.optionalKey(Schema.String),
    blockedBy: Schema.optionalKey(Schema.Array(Schema.String))
  }))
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
])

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
])
export type MessagePart = typeof MessagePart.Type

export const UserPart = Schema.Union([TextPart, FileRef, QuotePart])
export type UserPart = typeof UserPart.Type

export const Author = Schema.Union([
  Schema.TaggedStruct("Person", { userId: UserId, name: Schema.optionalKey(Schema.String) }),
  Schema.TaggedStruct("Agent", {
    agentId: AgentId,
    name: Schema.optionalKey(Schema.String),
    onBehalfOf: Schema.optionalKey(UserId)
  }),
  Schema.TaggedStruct("App", { toolCallId: ToolCallId, serverName: Schema.String }),
  Schema.TaggedStruct("System", {})
])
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

export const MessageSettled = Schema.TaggedStruct("MessageSettled", { message: Message })

export const MessagesRetracted = Schema.TaggedStruct("MessagesRetracted", {
  messageIds: Schema.NonEmptyArray(MessageId),
  reason: Schema.Literals(["superseded", "dropped"])
})

export const BranchSelected = Schema.TaggedStruct("BranchSelected", {
  leafId: MessageId,
  cause: Schema.Literals(["person", "turn"])
})

export const ConversationEvent = Schema.Union([MessageSettled, MessagesRetracted, BranchSelected]).pipe(
  Schema.toTaggedUnion("_tag")
)
export type ConversationEvent = typeof ConversationEvent.Type

const NotOnTheWire = new Set(["file", "tool-approval-request"])

const allowedOnTheWire = Schema.makeFilter<{ readonly type: string }>(
  (part) => !NotOnTheWire.has(part.type) || `part type ${part.type} must be sent as file-ref or a request`
)

export const ResponseStreamPart = Response.StreamPart().check(allowedOnTheWire)

export const ViewPatchPart = Schema.Struct({
  type: Schema.Literal("view-patch"),
  viewId: ViewId,
  format: Schema.NonEmptyString,
  patch: Schema.Unknown
})

export const ToolIdentityPart = Schema.Struct({
  type: Schema.Literal("tool-identity"),
  toolCallId: ToolCallId,
  tool: ToolIdentity
})

export const PreviewPart = Schema.Union([
  ResponseStreamPart,
  FileRef,
  ViewPart,
  ViewPatchPart,
  McpAppPart,
  TodoPart,
  SubagentPart,
  NoticePart,
  SuggestionsPart,
  CitationPart,
  ToolIdentityPart
])
export type PreviewPart = typeof PreviewPart.Type

export const LimitKind = Schema.Literals(["modelSteps", "budget", "context", "output", "rate", "time"])

export const TurnOutcome = Schema.Union([
  Schema.TaggedStruct("Completed", {}),
  Schema.TaggedStruct("Interrupted", { by: Schema.Literals(["person", "system", "parent"]) }),
  Schema.TaggedStruct("Failed", { message: Schema.String, retryable: Schema.Boolean }),
  Schema.TaggedStruct("LimitReached", { limit: LimitKind, resetsAt: Schema.optionalKey(Instant) }),
  Schema.TaggedStruct("RouteRefused", { floor: PrivacyFloor, needed: Processing })
])
export type TurnOutcome = typeof TurnOutcome.Type

export const QueueItem = Schema.Struct({
  id: ClientMessageId,
  parts: Schema.NonEmptyArray(UserPart),
  settings: SettingsValues,
  enqueuedAt: Instant,
  device: Schema.NullOr(Device),
  initiator: Initiator
})
export type QueueItem = typeof QueueItem.Type

export const TurnStarted = Schema.TaggedStruct("TurnStarted", {
  turnId: TurnId,
  answers: Schema.NonEmptyArray(MessageId)
})

export const PreviewStarted = Schema.TaggedStruct("PreviewStarted", {
  messageId: MessageId,
  turnId: TurnId,
  parentId: Schema.NullOr(MessageId),
  author: Author
})

export const PreviewStreamed = Schema.TaggedStruct("PreviewStreamed", { messageId: MessageId, part: PreviewPart })

export const PreviewDropped = Schema.TaggedStruct("PreviewDropped", {
  messageIds: Schema.NonEmptyArray(MessageId),
  reason: Schema.Literals(["superseded", "discarded"])
})

export const TurnSteered = Schema.TaggedStruct("TurnSteered", { turnId: TurnId, messageId: ClientMessageId })

export const QueueChanged = Schema.TaggedStruct("QueueChanged", {
  items: Schema.Array(QueueItem),
  held: Schema.Boolean
})

export const TurnEnded = Schema.TaggedStruct("TurnEnded", {
  turnId: TurnId,
  outcome: TurnOutcome,
  usage: Schema.optionalKey(Usage),
  cost: Schema.optionalKey(Cost)
})

export const RunEvent = Schema.Union([
  TurnStarted,
  PreviewStarted,
  PreviewStreamed,
  PreviewDropped,
  TurnSteered,
  QueueChanged,
  TurnEnded
]).pipe(Schema.toTaggedUnion("_tag"))
export type RunEvent = typeof RunEvent.Type

export const RequestOrigin = Schema.Union([
  Schema.TaggedStruct("Turn", { turnId: TurnId }),
  Schema.TaggedStruct("App", { toolCallId: ToolCallId, serverName: Schema.String }),
  Schema.TaggedStruct("Child", { childThreadId: ThreadId, turnId: Schema.NullOr(TurnId) })
])
export type RequestOrigin = typeof RequestOrigin.Type

export const RequestBody = Schema.Union([
  Schema.TaggedStruct("Permission", {
    toolCallId: ToolCallId,
    tool: ToolIdentity,
    toolDefinitionHash: Schema.NonEmptyString,
    definitionChanged: Schema.optionalKey(Schema.Struct({ previousHash: Schema.String, diff: Schema.String })),
    title: Schema.String,
    actionLabel: Schema.optionalKey(Schema.String),
    description: Schema.optionalKey(Schema.String),
    input: Schema.Unknown,
    reason: Schema.optionalKey(Schema.String),
    rememberChoices: Schema.Array(Choice),
    defaultToDeny: Schema.Boolean,
    editableInput: Schema.Boolean
  }),
  Schema.TaggedStruct("Question", {
    questions: Schema.NonEmptyArray(Schema.Struct({
      id: Schema.String,
      header: Schema.optionalKey(Schema.String),
      prompt: Schema.String,
      options: Schema.Array(Choice),
      multiSelect: Schema.Boolean,
      allowFreeText: Schema.Boolean
    }))
  }),
  Schema.TaggedStruct("Plan", { plan: Schema.String, editable: Schema.Boolean }),
  Schema.TaggedStruct("Form", {
    title: Schema.optionalKey(Schema.String),
    message: Schema.String,
    schema: Schema.Json,
    serverName: Schema.optionalKey(Schema.String)
  }),
  Schema.TaggedStruct("SignIn", {
    message: Schema.String,
    url: Schema.String,
    serverName: Schema.optionalKey(Schema.String)
  }),
  Schema.TaggedStruct("Secret", { label: Schema.String, reason: Schema.String }),
  Schema.TaggedStruct("RouteChange", { from: Processing, to: Processing, floor: PrivacyFloor, reason: Schema.String })
])
export type RequestBody = typeof RequestBody.Type

export const Request = Schema.Struct({
  id: RequestId,
  origin: RequestOrigin,
  anchor: Schema.Struct({
    messageId: Schema.NullOr(MessageId),
    toolCallId: Schema.NullOr(ToolCallId)
  }),
  openedAt: Instant,
  expiresAt: Schema.optionalKey(Instant),
  channels: Schema.NonEmptyArray(Channel),
  mayNotRespond: Schema.Array(UserId),
  body: RequestBody
})
export type Request = typeof Request.Type

export const QuestionAnswer = Schema.Union([
  Schema.TaggedStruct("Answered", { selected: Schema.Array(ChoiceId), text: Schema.optionalKey(Schema.String) }),
  Schema.TaggedStruct("Unanswered", { why: Schema.Literals(["skipped", "replied_in_chat", "dismissed"]) })
])

export const RequestResponse = Schema.Union([
  Schema.TaggedStruct("Allow", { remember: Schema.NullOr(ChoiceId), updatedInput: Schema.optionalKey(Schema.Unknown) }),
  Schema.TaggedStruct("Deny", { message: Schema.optionalKey(Schema.String), interrupt: Schema.Boolean }),
  Schema.TaggedStruct("Answer", { answers: Schema.Record(Schema.String, QuestionAnswer) }),
  Schema.TaggedStruct("PlanAccepted", { editedPlan: Schema.optionalKey(Schema.String) }),
  Schema.TaggedStruct("PlanRejected", { feedback: Schema.optionalKey(Schema.String) }),
  Schema.TaggedStruct("FormSubmitted", { values: Schema.Json }),
  Schema.TaggedStruct("Declined", {})
])
export type RequestResponse = typeof RequestResponse.Type

export const Resolution = Schema.Union([
  Schema.TaggedStruct("Responded", { response: RequestResponse, by: Actor }),
  Schema.TaggedStruct("SecretProvided", { by: Actor }),
  Schema.TaggedStruct("Completed", {})
])
export type Resolution = typeof Resolution.Type

export const WithdrawReason = Schema.Literals([
  "interrupted",
  "timeout",
  "expired",
  "turn-ended",
  "superseded",
  "app-closed",
  "child-ended"
])
export type WithdrawReason = typeof WithdrawReason.Type

export const RequestOpened = Schema.TaggedStruct("RequestOpened", { request: Request })
export const RequestResolved = Schema.TaggedStruct("RequestResolved", { requestId: RequestId, resolution: Resolution })
export const RequestWithdrawn = Schema.TaggedStruct("RequestWithdrawn", { requestId: RequestId, reason: WithdrawReason })

export const RequestEvent = Schema.Union([RequestOpened, RequestResolved, RequestWithdrawn]).pipe(
  Schema.toTaggedUnion("_tag")
)
export type RequestEvent = typeof RequestEvent.Type

export const RequestStatus = Schema.Union([
  Schema.TaggedStruct("Open", {}),
  Schema.TaggedStruct("Resolved", { resolution: Resolution }),
  Schema.TaggedStruct("Withdrawn", { reason: WithdrawReason })
])
export type RequestStatus = typeof RequestStatus.Type

export const RequestsState = Schema.Struct({
  entries: Schema.Record(RequestId, Schema.Struct({ request: Request, status: RequestStatus }))
})
export type RequestsState = typeof RequestsState.Type

export const Retention = Schema.Union([
  Schema.TaggedStruct("Indefinite", {}),
  Schema.TaggedStruct("Days", { days: Schema.Natural })
])

export const RedactionPoint = Schema.Literals(["composer", "backend", "off"])

export const ThreadSettings = Schema.Struct({
  instructions: Schema.optionalKey(Schema.String),
  values: SettingsValues,
  privacyFloor: PrivacyFloor,
  redaction: RedactionPoint
})
export type ThreadSettings = typeof ThreadSettings.Type

export const Share = Schema.Struct({ shareId: ShareId, createdAt: Instant, expiresAt: Schema.NullOr(Instant) })

export const ThreadCreated = Schema.TaggedStruct("ThreadCreated", {
  forkedFrom: Schema.NullOr(Schema.Struct({
    threadId: PersistentThreadId,
    atMessageId: MessageId,
    quote: Schema.optionalKey(QuoteRange)
  })),
  compareGroup: Schema.NullOr(CompareGroupId),
  settings: ThreadSettings
})
export const ThreadRetitled = Schema.TaggedStruct("ThreadRetitled", {
  title: Schema.String,
  by: Schema.Literals(["person", "auto"])
})
export const ThreadSettingsChanged = Schema.TaggedStruct("ThreadSettingsChanged", { settings: ThreadSettings })
export const RetentionChanged = Schema.TaggedStruct("RetentionChanged", { retention: Retention })
export const SharesChanged = Schema.TaggedStruct("SharesChanged", { shares: Schema.Array(Share) })
export const RouteChanged = Schema.TaggedStruct("RouteChanged", { processing: Processing })
export const ThreadDeleted = Schema.TaggedStruct("ThreadDeleted", {})

export const ThreadMetaEvent = Schema.Union([
  ThreadCreated,
  ThreadRetitled,
  ThreadSettingsChanged,
  RetentionChanged,
  SharesChanged,
  RouteChanged,
  ThreadDeleted
]).pipe(Schema.toTaggedUnion("_tag"))
export type ThreadMetaEvent = typeof ThreadMetaEvent.Type

export const ThreadMetaState = Schema.Struct({
  created: Schema.Boolean,
  title: Schema.NullOr(Schema.String),
  forkedFrom: Schema.NullOr(Schema.Struct({ threadId: PersistentThreadId, atMessageId: MessageId })),
  compareGroup: Schema.NullOr(CompareGroupId),
  settings: Schema.NullOr(ThreadSettings),
  retention: Retention,
  shares: Schema.Array(Share),
  processing: Schema.NullOr(Processing),
  deleted: Schema.Boolean
})
export type ThreadMetaState = typeof ThreadMetaState.Type

const FileUnavailableReason = Schema.Literals(["deleted", "retention", "thread-deleted"])

export const FileUnavailable = Schema.TaggedStruct("FileUnavailable", {
  fileId: FileId,
  reason: FileUnavailableReason
})

export const FileEvent = Schema.Union([FileUnavailable]).pipe(Schema.toTaggedUnion("_tag"))
export type FileEvent = typeof FileEvent.Type

export const FilesState = Schema.Struct({
  unavailable: Schema.Record(FileId, FileUnavailableReason)
})
export type FilesState = typeof FilesState.Type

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

export const GrantScope = Schema.Union([
  Schema.TaggedStruct("Thread", { threadId: PersistentThreadId }),
  Schema.TaggedStruct("Group", { group: Schema.Array(Schema.String) }),
  Schema.TaggedStruct("Account", {})
])
export type GrantScope = typeof GrantScope.Type

export const Grant = Schema.Struct({
  grantId: GrantId,
  tool: ToolIdentity,
  toolDefinitionHash: Schema.NonEmptyString,
  scope: GrantScope,
  label: Schema.String,
  grantedAt: Instant,
  grantedBy: Actor,
  expiresAt: Schema.NullOr(Instant)
})
export type Grant = typeof Grant.Type

export const ThreadEventBody = Schema.Union([
  ConversationEvent,
  RunEvent,
  RequestEvent,
  ThreadMetaEvent,
  FileEvent,
  AppEvent
])
export type ThreadEventBody = typeof ThreadEventBody.Type

export const ThreadEvent = Schema.TaggedStruct("Event", {
  threadId: ThreadId,
  seq: Sequence,
  at: Instant,
  device: Schema.NullOr(Device),
  initiator: Initiator,
  commandId: Schema.NullOr(CommandId),
  body: ThreadEventBody
})
export type ThreadEvent = typeof ThreadEvent.Type

export const ThreadSignalBody = Schema.Union([
  Schema.TaggedStruct("Status", { phase: Schema.Literals(["requesting", "thinking", "compacting", "working"]) }),
  Schema.TaggedStruct("Retrying", { attempt: Schema.Natural, retryAt: Instant, reason: Schema.String }),
  Schema.TaggedStruct("RateLimited", { resetsAt: Schema.optionalKey(Instant), detail: Schema.String }),
  Schema.TaggedStruct("ToolProgress", {
    toolCallId: ToolCallId,
    elapsedMs: Schema.Natural,
    message: Schema.optionalKey(Schema.String)
  }),
  Schema.TaggedStruct("TaskProgress", { childThreadId: ThreadId, message: Schema.String }),
  Schema.TaggedStruct("ThinkingTokens", { count: Schema.Natural })
])
export type ThreadSignalBody = typeof ThreadSignalBody.Type

export const ThreadSignal = Schema.TaggedStruct("Signal", {
  threadId: ThreadId,
  at: Instant,
  turnId: Schema.NullOr(TurnId),
  body: ThreadSignalBody
})
export type ThreadSignal = typeof ThreadSignal.Type

export const ThreadStreamItem = Schema.Union([ThreadEvent, ThreadSignal])
export type ThreadStreamItem = typeof ThreadStreamItem.Type

export const MessageEntry = Schema.Struct({
  message: Message,
  device: Schema.NullOr(Device),
  initiator: Initiator,
  settledAt: Sequence
})
export type MessageEntry = typeof MessageEntry.Type

export const Tombstone = Schema.Struct({ parentId: Schema.NullOr(MessageId) })

export const ConversationState = Schema.Struct({
  messages: Schema.Record(MessageId, MessageEntry),
  retracted: Schema.Record(MessageId, Tombstone),
  activeLeaf: Schema.NullOr(MessageId)
})
export type ConversationState = typeof ConversationState.Type

export const Preview = Schema.Struct({
  messageId: MessageId,
  turnId: TurnId,
  parentId: Schema.NullOr(MessageId),
  author: Author,
  parts: Schema.Array(PreviewPart)
})
export type Preview = typeof Preview.Type

export const OpenTurn = Schema.Struct({
  turnId: TurnId,
  answers: Schema.NonEmptyArray(MessageId),
  startedAt: Instant
})

export const RunState = Schema.Struct({
  openTurn: Schema.NullOr(OpenTurn),
  lastOutcome: Schema.NullOr(TurnOutcome),
  previews: Schema.Record(MessageId, Preview),
  queue: Schema.Array(QueueItem),
  queueHeld: Schema.Boolean,
  steers: Schema.Array(MessageId),
  usage: Usage,
  cost: Schema.Array(Cost)
})
export type RunState = typeof RunState.Type

export const ThreadState = Schema.Struct({
  threadId: ThreadId,
  cursor: Schema.NullOr(Sequence),
  conversation: ConversationState,
  run: RunState,
  requests: RequestsState,
  meta: ThreadMetaState,
  files: FilesState,
  apps: AppsState
})
export type ThreadState = typeof ThreadState.Type

export const ThreadSnapshot = ThreadState
export type ThreadSnapshot = ThreadState

const tag = <T extends string>(name: T) => `@chat-primitives/protocol/${name}` as const

export class ThreadNotFound extends Schema.TaggedError<ThreadNotFound>(tag("ThreadNotFound"))(
  "ThreadNotFound",
  { threadId: ThreadId }
) {}

export class ThreadIsGhost extends Schema.TaggedError<ThreadIsGhost>(tag("ThreadIsGhost"))(
  "ThreadIsGhost",
  { threadId: GhostThreadId }
) {}

export class ThreadExists extends Schema.TaggedError<ThreadExists>(tag("ThreadExists"))(
  "ThreadExists",
  { threadId: ThreadId }
) {}

export class CursorExpired extends Schema.TaggedError<CursorExpired>(tag("CursorExpired"))(
  "CursorExpired",
  { threadId: ThreadId, head: Schema.NullOr(Sequence) }
) {}

export class SendRejected extends Schema.TaggedError<SendRejected>(tag("SendRejected"))(
  "SendRejected",
  {
    reason: Schema.Literals([
      "thread-closed",
      "parent-not-found",
      "turn-in-progress",
      "invalid-parts",
      "limit-reached",
      "unauthorized"
    ]),
    detail: Schema.optionalKey(Schema.String)
  }
) {}

export class MessageNotFound extends Schema.TaggedError<MessageNotFound>(tag("MessageNotFound"))(
  "MessageNotFound",
  { messageId: MessageId }
) {}

export class TurnInProgress extends Schema.TaggedError<TurnInProgress>(tag("TurnInProgress"))(
  "TurnInProgress",
  { turnId: TurnId }
) {}

export class QueueItemStarted extends Schema.TaggedError<QueueItemStarted>(tag("QueueItemStarted"))(
  "QueueItemStarted",
  { id: MessageId }
) {}

export class QueueItemNotFound extends Schema.TaggedError<QueueItemNotFound>(tag("QueueItemNotFound"))(
  "QueueItemNotFound",
  { id: MessageId }
) {}

export class RequestClosed extends Schema.TaggedError<RequestClosed>(tag("RequestClosed"))(
  "RequestClosed",
  { requestId: RequestId, status: RequestStatus }
) {}

export class RequestMismatch extends Schema.TaggedError<RequestMismatch>(tag("RequestMismatch"))(
  "RequestMismatch",
  { requestId: RequestId, expected: Schema.String }
) {}

export class NotAllowedToRespond extends Schema.TaggedError<NotAllowedToRespond>(tag("NotAllowedToRespond"))(
  "NotAllowedToRespond",
  { requestId: RequestId, reason: Schema.Literals(["requester", "channel", "not-a-member"]) }
) {}

export const TurnDisposition = Schema.Union([
  Schema.TaggedStruct("Started", { turnId: TurnId }),
  Schema.TaggedStruct("Queued", { position: Schema.Natural }),
  Schema.TaggedStruct("Steered", { turnId: TurnId })
])
export type TurnDisposition = typeof TurnDisposition.Type

export const TurnAccepted = Schema.Struct({ messageId: MessageId, disposition: TurnDisposition })
export type TurnAccepted = typeof TurnAccepted.Type

const command = { commandId: CommandId, threadId: ThreadId }

export const SendTurn = Schema.Struct({
  ...command,
  messageId: ClientMessageId,
  parentId: Schema.optionalKey(MessageId),
  parts: Schema.NonEmptyArray(UserPart),
  mode: Schema.Literals(["queue", "steer"]),
  settings: SettingsValues,
  redactedBy: Schema.optionalKey(Schema.Literal("composer"))
})
export type SendTurn = typeof SendTurn.Type

export const QueueEdit = Schema.Union([
  Schema.TaggedStruct("Remove", { id: MessageId }),
  Schema.TaggedStruct("Replace", { id: MessageId, parts: Schema.NonEmptyArray(UserPart) }),
  Schema.TaggedStruct("Move", { id: MessageId, toIndex: Schema.Natural }),
  Schema.TaggedStruct("SendNow", { id: MessageId })
])
export type QueueEdit = typeof QueueEdit.Type
