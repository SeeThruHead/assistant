import { Array, DateTime, Option, Record, Schema } from "effect"
import { Response } from "effect/ai"
import { dual } from "effect/Function"
import { Device, Initiator } from "./Actor.ts"
import * as Cost from "./Cost.ts"
import { ClientMessageId, Instant, MessageId, ToolCallId, TurnId, ViewId } from "./Ids.ts"
import { Author } from "./Message.ts"
import {
  CitationPart,
  FileRef,
  McpAppPart,
  NoticePart,
  SubagentPart,
  SuggestionsPart,
  TodoPart,
  ToolIdentity,
  UserPart,
  ViewPart
} from "./MessagePart.ts"
import { PrivacyFloor, Processing } from "./Processing.ts"
import { SettingsValues } from "./Settings.ts"
import * as Usage from "./Usage.ts"

const notOnTheWire: ReadonlySet<string> = new Set(["file", "tool-approval-request"])

const allowedOnTheWire = Schema.makeFilter<{ readonly type: string }>(
  (part) => !notOnTheWire.has(part.type) || `part type ${part.type} must be sent as file-ref or a request`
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

export type LimitKind = typeof LimitKind.Type

export const TurnOutcome = Schema.Union([
  Schema.TaggedStruct("Completed", {}),
  Schema.TaggedStruct("Interrupted", { by: Schema.Literals(["person", "system", "parent"]) }),
  Schema.TaggedStruct("Failed", { message: Schema.String, retryable: Schema.Boolean }),
  Schema.TaggedStruct("LimitReached", { limit: LimitKind, resetsAt: Schema.optionalKey(Instant) }),
  Schema.TaggedStruct("RouteRefused", { floor: PrivacyFloor, needed: Processing })
]).pipe(Schema.toTaggedUnion("_tag"))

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
  usage: Schema.optionalKey(Usage.Usage),
  cost: Schema.optionalKey(Cost.Cost)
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
  usage: Usage.Usage,
  cost: Schema.Array(Cost.Cost)
})

export type RunState = typeof RunState.Type

export type Stamped = { readonly body: RunEvent; readonly at: DateTime.Utc }

export const empty: RunState = {
  openTurn: null,
  lastOutcome: null,
  previews: {},
  queue: [],
  queueHeld: false,
  steers: [],
  usage: Usage.empty,
  cost: []
}

type Delta = Extract<PreviewPart, { readonly type: "text-delta" | "reasoning-delta" | "tool-params-delta" }>

const isDelta = (part: PreviewPart): part is Delta =>
  part.type === "text-delta" || part.type === "reasoning-delta" || part.type === "tool-params-delta"

const continues =
  (delta: Delta) =>
  (part: PreviewPart): part is Delta =>
    isDelta(part) && part.type === delta.type && part.id === delta.id

const joined = (earlier: Delta, delta: Delta): PreviewPart =>
  Response.makePart(earlier.type, { id: earlier.id, delta: earlier.delta + delta.delta, metadata: earlier.metadata })

const joinDelta = (parts: ReadonlyArray<PreviewPart>, delta: Delta): ReadonlyArray<PreviewPart> =>
  parts.some(continues(delta))
    ? parts.map((earlier) => (continues(delta)(earlier) ? joined(earlier, delta) : earlier))
    : Array.append(parts, delta)

export const appendPart: {
  (part: PreviewPart): (parts: ReadonlyArray<PreviewPart>) => ReadonlyArray<PreviewPart>
  (parts: ReadonlyArray<PreviewPart>, part: PreviewPart): ReadonlyArray<PreviewPart>
} = dual(2, (parts: ReadonlyArray<PreviewPart>, part: PreviewPart): ReadonlyArray<PreviewPart> =>
  isDelta(part) ? joinDelta(parts, part) : Array.append(parts, part)
)

export const forget: {
  (ids: ReadonlyArray<MessageId>): (state: RunState) => RunState
  (state: RunState, ids: ReadonlyArray<MessageId>): RunState
} = dual(2, (state: RunState, ids: ReadonlyArray<MessageId>): RunState =>
  ids.some((id) => Record.has(state.previews, id))
    ? { ...state, previews: Record.filter(state.previews, (preview) => !ids.includes(preview.messageId)) }
    : state
)

const startTurn = (state: RunState, started: typeof TurnStarted.Type, at: DateTime.Utc): RunState => ({
  ...state,
  openTurn: { turnId: started.turnId, answers: started.answers, startedAt: at },
  steers: state.steers.filter((id) => !started.answers.includes(id))
})

const startPreview = (state: RunState, started: typeof PreviewStarted.Type): RunState =>
  Record.has(state.previews, started.messageId)
    ? state
    : {
        ...state,
        previews: Record.set(state.previews, started.messageId, {
          messageId: started.messageId,
          turnId: started.turnId,
          parentId: started.parentId,
          author: started.author,
          parts: []
        })
      }

const streamPreview = (state: RunState, streamed: typeof PreviewStreamed.Type): RunState =>
  Option.match(Record.get(state.previews, streamed.messageId), {
    onNone: () => state,
    onSome: (preview) => ({
      ...state,
      previews: Record.set(state.previews, preview.messageId, {
        ...preview,
        parts: appendPart(preview.parts, streamed.part)
      })
    })
  })

const steer = (state: RunState, messageId: MessageId): RunState =>
  state.steers.includes(messageId) ? state : { ...state, steers: Array.append(state.steers, messageId) }

const endTurn = (state: RunState, ended: typeof TurnEnded.Type): RunState => {
  if (state.openTurn?.turnId !== ended.turnId) return state

  return {
    ...state,
    openTurn: null,
    lastOutcome: ended.outcome,
    previews: Record.filter(state.previews, (preview) => preview.turnId !== ended.turnId),
    usage: ended.usage === undefined ? state.usage : Usage.combine(state.usage, ended.usage),
    cost: ended.cost === undefined ? state.cost : Cost.add(state.cost, ended.cost)
  }
}

export const apply: {
  (event: Stamped): (state: RunState) => RunState
  (state: RunState, event: Stamped): RunState
} = dual(2, (state: RunState, event: Stamped): RunState =>
  RunEvent.match(event.body, {
    TurnStarted: (started) => startTurn(state, started, event.at),
    PreviewStarted: (started) => startPreview(state, started),
    PreviewStreamed: (streamed) => streamPreview(state, streamed),
    PreviewDropped: ({ messageIds }) => forget(state, messageIds),
    TurnSteered: ({ messageId }) => steer(state, messageId),
    QueueChanged: ({ items, held }) => ({ ...state, queue: items, queueHeld: held }),
    TurnEnded: (ended) => endTurn(state, ended)
  })
)
