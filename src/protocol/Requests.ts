import { Option, Record, Schema } from "effect"
import { dual } from "effect/Function"
import { Actor, Channel } from "./Actor.ts"
import { ChoiceId, Instant, MessageId, RequestId, ToolCallId, TurnId, UserId } from "./Ids.ts"
import { ToolIdentity } from "./MessagePart.ts"
import { PrivacyFloor, Processing } from "./Processing.ts"
import { Choice } from "./Settings.ts"
import { ThreadId } from "./ThreadId.ts"

export const RequestOrigin = Schema.Union([
  Schema.TaggedStruct("Turn", { turnId: TurnId }),
  Schema.TaggedStruct("App", { toolCallId: ToolCallId, serverName: Schema.String }),
  Schema.TaggedStruct("Child", { childThreadId: ThreadId, turnId: Schema.NullOr(TurnId) })
]).pipe(Schema.toTaggedUnion("_tag"))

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
    questions: Schema.NonEmptyArray(
      Schema.Struct({
        id: Schema.String,
        header: Schema.optionalKey(Schema.String),
        prompt: Schema.String,
        options: Schema.Array(Choice),
        multiSelect: Schema.Boolean,
        allowFreeText: Schema.Boolean
      })
    )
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
  Schema.TaggedStruct("RouteChange", {
    from: Processing,
    to: Processing,
    floor: PrivacyFloor,
    reason: Schema.String
  })
]).pipe(Schema.toTaggedUnion("_tag"))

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
]).pipe(Schema.toTaggedUnion("_tag"))

export const RequestResponse = Schema.Union([
  Schema.TaggedStruct("Allow", {
    remember: Schema.NullOr(ChoiceId),
    updatedInput: Schema.optionalKey(Schema.Unknown)
  }),
  Schema.TaggedStruct("Deny", { message: Schema.optionalKey(Schema.String), interrupt: Schema.Boolean }),
  Schema.TaggedStruct("Answer", { answers: Schema.Record(Schema.String, QuestionAnswer) }),
  Schema.TaggedStruct("PlanAccepted", { editedPlan: Schema.optionalKey(Schema.String) }),
  Schema.TaggedStruct("PlanRejected", { feedback: Schema.optionalKey(Schema.String) }),
  Schema.TaggedStruct("FormSubmitted", { values: Schema.Json }),
  Schema.TaggedStruct("Declined", {})
]).pipe(Schema.toTaggedUnion("_tag"))

export type RequestResponse = typeof RequestResponse.Type

export const Resolution = Schema.Union([
  Schema.TaggedStruct("Responded", { response: RequestResponse, by: Actor }),
  Schema.TaggedStruct("SecretProvided", { by: Actor }),
  Schema.TaggedStruct("Completed", {})
]).pipe(Schema.toTaggedUnion("_tag"))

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

export const RequestResolved = Schema.TaggedStruct("RequestResolved", {
  requestId: RequestId,
  resolution: Resolution
})

export const RequestWithdrawn = Schema.TaggedStruct("RequestWithdrawn", {
  requestId: RequestId,
  reason: WithdrawReason
})

export const RequestEvent = Schema.Union([RequestOpened, RequestResolved, RequestWithdrawn]).pipe(
  Schema.toTaggedUnion("_tag")
)

export type RequestEvent = typeof RequestEvent.Type

export const RequestStatus = Schema.Union([
  Schema.TaggedStruct("Open", {}),
  Schema.TaggedStruct("Resolved", { resolution: Resolution }),
  Schema.TaggedStruct("Withdrawn", { reason: WithdrawReason })
]).pipe(Schema.toTaggedUnion("_tag"))

export type RequestStatus = typeof RequestStatus.Type

export const RequestEntry = Schema.Struct({ request: Request, status: RequestStatus })

export type RequestEntry = typeof RequestEntry.Type

export const RequestsState = Schema.Struct({
  entries: Schema.Record(RequestId, RequestEntry)
})

export type RequestsState = typeof RequestsState.Type

export const empty: RequestsState = { entries: {} }

export const isOpen = (entry: RequestEntry): boolean => RequestStatus.guards.Open(entry.status)

const close = (state: RequestsState, id: RequestId, status: RequestStatus): RequestsState =>
  Option.match(Option.filter(Record.get(state.entries, id), isOpen), {
    onNone: () => state,
    onSome: (entry) => ({ entries: Record.set(state.entries, id, { ...entry, status }) })
  })

const open = (state: RequestsState, request: Request): RequestsState =>
  Record.has(state.entries, request.id)
    ? state
    : { entries: Record.set(state.entries, request.id, { request, status: RequestStatus.cases.Open.make({}) }) }

export const apply: {
  (event: RequestEvent): (state: RequestsState) => RequestsState
  (state: RequestsState, event: RequestEvent): RequestsState
} = dual(2, (state: RequestsState, event: RequestEvent): RequestsState =>
  RequestEvent.match(event, {
    RequestOpened: ({ request }) => open(state, request),
    RequestResolved: ({ requestId, resolution }) =>
      close(state, requestId, RequestStatus.cases.Resolved.make({ resolution })),
    RequestWithdrawn: ({ requestId, reason }) => close(state, requestId, RequestStatus.cases.Withdrawn.make({ reason }))
  })
)

const isFromTurn =
  (turnId: TurnId) =>
  (origin: RequestOrigin): boolean =>
    RequestOrigin.match(origin, { Turn: (turn) => turn.turnId === turnId, App: () => false, Child: () => false })

export const openFromTurn: {
  (turnId: TurnId): (state: RequestsState) => ReadonlyArray<RequestId>
  (state: RequestsState, turnId: TurnId): ReadonlyArray<RequestId>
} = dual(2, (state: RequestsState, turnId: TurnId): ReadonlyArray<RequestId> =>
  Record.values(state.entries)
    .filter((entry) => isOpen(entry) && isFromTurn(turnId)(entry.request.origin))
    .map((entry) => entry.request.id)
)

type ResponseTag = RequestResponse["_tag"]

const responsesByKind: Readonly<Record<RequestBody["_tag"], ReadonlyArray<ResponseTag>>> = {
  Permission: ["Allow", "Deny"],
  Question: ["Answer", "Declined"],
  Plan: ["PlanAccepted", "PlanRejected"],
  Form: ["FormSubmitted", "Declined"],
  SignIn: ["Declined"],
  Secret: ["Declined"],
  RouteChange: ["Allow", "Deny"]
}

export const responsesFor = (body: RequestBody): ReadonlyArray<ResponseTag> => responsesByKind[body._tag]

const remembersRoute = (body: RequestBody, response: RequestResponse): boolean =>
  RequestBody.guards.RouteChange(body) && RequestResponse.guards.Allow(response) && response.remember !== null

export const accepts: {
  (response: RequestResponse): (body: RequestBody) => boolean
  (body: RequestBody, response: RequestResponse): boolean
} = dual(
  2,
  (body: RequestBody, response: RequestResponse): boolean =>
    responsesFor(body).includes(response._tag) && !remembersRoute(body, response)
)
