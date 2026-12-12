import { Grants, Ids, MessagePart, Requests, Settings, ThreadId } from "@chat-primitives/core/protocol"
import { type DateTime, Match, Option, Schema } from "effect"
import { PermissionDecision, type PermissionRequest } from "../session/SessionRequests.ts"

const [TurnOrigin, AppOrigin, ChildOrigin] = Requests.RequestOrigin.members

const [ThreadScope, , AccountScope] = Grants.GrantScope.members

const [PermissionBody, , PlanBody] = Requests.RequestBody.members

const planTool = "ExitPlanMode"

const decodePlanText = Schema.decodeUnknownOption(Schema.String)

const planTextOf = (request: PermissionRequest) => Option.getOrElse(decodePlanText(request.input["plan"]), () => "")

export type PermissionBody = typeof PermissionBody.Type

const [Allow, Deny, Answer, PlanAccepted, PlanRejected, FormSubmitted, Declined] = Requests.RequestResponse.members

const allowOrDeny = Schema.Union([Allow, Deny])

const responsesFor = (body: Requests.RequestBody): Schema.Top =>
  Match.valueTags(body, {
    Permission: () => allowOrDeny,
    Question: () => Schema.Union([Answer, Declined]),
    Plan: () => Schema.Union([PlanAccepted, PlanRejected]),
    Form: () => Schema.Union([FormSubmitted, Declined]),
    SignIn: () => Declined,
    Secret: () => Declined,
    RouteChange: () => allowOrDeny
  })

const threadChoice: typeof Settings.Choice.Type = { id: Ids.ChoiceId.make("thread"), label: "Always allow in this thread" }

const accountChoice: typeof Settings.Choice.Type = { id: Ids.ChoiceId.make("account"), label: "Always allow" }

const isPersistent = Schema.is(ThreadId.PersistentThreadId)

const childThreadOf = (threadId: ThreadId.ThreadId, agentId: typeof Ids.AgentId.Type) =>
  Schema.decodeSync(ThreadId.ThreadId)(`agent:${agentId}:of:${threadId}`)

const originOf = (request: PermissionRequest, turnId: Ids.TurnId) =>
  request.agentId === undefined
    ? TurnOrigin.make({ turnId })
    : ChildOrigin.make({ childThreadId: childThreadOf(request.threadId, request.agentId), turnId })

const titleOf = (request: PermissionRequest, tool: MessagePart.ToolIdentity) =>
  request.title ?? `Allow ${request.displayName ?? tool.name}?`

export const ChatRequests = {
  idOf: (request: PermissionRequest) => Ids.RequestId.make(`permission:${request.toolCallId}`),

  rememberChoices: (threadId: ThreadId.ThreadId): ReadonlyArray<typeof Settings.Choice.Type> =>
    ThreadId.kind(threadId) === "ghost" ? [accountChoice] : [threadChoice, accountChoice],

  permission: (opened: {
    readonly request: PermissionRequest
    readonly turnId: Ids.TurnId
    readonly tool: MessagePart.ToolIdentity
    readonly toolDefinitionHash: string
    readonly definitionChanged: Option.Option<{ readonly previousHash: string; readonly diff: string }>
    readonly at: DateTime.Utc
  }): Requests.Request => ({
    id: ChatRequests.idOf(opened.request),
    origin: originOf(opened.request, opened.turnId),
    anchor: { messageId: null, toolCallId: opened.request.toolCallId },
    openedAt: opened.at,
    channels: ["screen"],
    mayNotRespond: [],
    body: PermissionBody.make({
      toolCallId: opened.request.toolCallId,
      tool: opened.tool,
      toolDefinitionHash: opened.toolDefinitionHash,
      ...Option.match(opened.definitionChanged, { onNone: () => ({}), onSome: (definitionChanged) => ({ definitionChanged }) }),
      title: titleOf(opened.request, opened.tool),
      ...(opened.request.description === undefined ? {} : { description: opened.request.description }),
      input: opened.request.input,
      ...(opened.request.decisionReason === undefined ? {} : { reason: opened.request.decisionReason }),
      rememberChoices: ChatRequests.rememberChoices(opened.request.threadId),
      defaultToDeny: opened.request.defaultToNo,
      editableInput: false
    })
  }),

  isPlan: (request: PermissionRequest) => request.toolName === planTool,

  plan: (opened: { readonly request: PermissionRequest; readonly turnId: Ids.TurnId; readonly at: DateTime.Utc }): Requests.Request => ({
    id: Ids.RequestId.make(`plan:${opened.request.toolCallId}`),
    origin: originOf(opened.request, opened.turnId),
    anchor: { messageId: null, toolCallId: opened.request.toolCallId },
    openedAt: opened.at,
    channels: ["screen"],
    mayNotRespond: [],
    body: PlanBody.make({ plan: planTextOf(opened.request), editable: true })
  }),

  planDecisionOf: (request: PermissionRequest, response: Requests.RequestResponse): PermissionDecision =>
    Match.value(response).pipe(
      Match.tag("PlanAccepted", ({ editedPlan }) =>
        PermissionDecision.cases.Allow.make(editedPlan === undefined ? {} : { updatedInput: { ...request.input, plan: editedPlan } })),
      Match.tag("PlanRejected", ({ feedback }) =>
        PermissionDecision.cases.Deny.make({ message: feedback ?? "The person rejected the plan.", interrupt: false })),
      Match.orElse(() => PermissionDecision.cases.Deny.make({ message: "The plan was not accepted.", interrupt: false }))
    ),

  appPermission: (opened: {
    readonly threadId: ThreadId.ThreadId
    readonly app: typeof MessagePart.McpAppPart.Type
    readonly tool: MessagePart.ToolIdentity
    readonly toolDefinitionHash: string
    readonly definitionChanged: Option.Option<{ readonly previousHash: string; readonly diff: string }>
    readonly input: unknown
    readonly requestId: Ids.RequestId
    readonly at: DateTime.Utc
  }): Requests.Request => ({
    id: opened.requestId,
    origin: AppOrigin.make({ toolCallId: opened.app.toolCallId, serverName: opened.app.serverName }),
    anchor: { messageId: null, toolCallId: opened.app.toolCallId },
    openedAt: opened.at,
    channels: ["screen"],
    mayNotRespond: [],
    body: PermissionBody.make({
      toolCallId: opened.app.toolCallId,
      tool: opened.tool,
      toolDefinitionHash: opened.toolDefinitionHash,
      ...Option.match(opened.definitionChanged, { onNone: () => ({}), onSome: (definitionChanged) => ({ definitionChanged }) }),
      title: `Allow the ${opened.app.serverName} app to use ${opened.tool.name}?`,
      input: opened.input,
      rememberChoices: ChatRequests.rememberChoices(opened.threadId),
      defaultToDeny: false,
      editableInput: false
    })
  }),

  isPermission: Schema.is(PermissionBody),

  fits: (body: Requests.RequestBody, response: Requests.RequestResponse): boolean => Schema.is(responsesFor(body))(response),

  rememberedChoice: (response: Requests.RequestResponse): Option.Option<typeof Ids.ChoiceId.Type> =>
    Match.value(response).pipe(
      Match.tag("Allow", ({ remember }) => Option.fromNullishOr(remember)),
      Match.orElse(() => Option.none())
    ),

  expectedFor: (body: Requests.RequestBody): string => `a response to a ${body._tag} request`,

  decisionOf: (response: Requests.RequestResponse): PermissionDecision =>
    Match.value(response).pipe(
      Match.tag("Allow", ({ updatedInput }) =>
        PermissionDecision.cases.Allow.make(
          Schema.is(Schema.Record(Schema.String, Schema.Json))(updatedInput) ? { updatedInput } : {}
        )),
      Match.tag("Deny", ({ message, interrupt }) =>
        PermissionDecision.cases.Deny.make({ message: message ?? "The person denied this.", interrupt })),
      Match.orElse(() => PermissionDecision.cases.Deny.make({ message: "The person did not allow this.", interrupt: false }))
    ),

  grantScopeOf: (remember: typeof Ids.ChoiceId.Type, threadId: ThreadId.ThreadId): Option.Option<typeof Grants.GrantScope.Type> =>
    Match.value(remember).pipe(
      Match.when("account", () => Option.some(AccountScope.make({}))),
      Match.when("thread", () =>
        isPersistent(threadId) ? Option.some(ThreadScope.make({ threadId })) : Option.none()),
      Match.orElse(() => Option.none())
    )
}
