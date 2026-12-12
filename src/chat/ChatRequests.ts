import { type DateTime, Match, Option, Schema } from "effect"
import {
  type AgentId,
  type Choice,
  ChoiceId,
  type GrantScope,
  GrantScope as GrantScopes,
  PersistentThreadId,
  type Request,
  RequestBody,
  RequestId,
  RequestOrigin,
  RequestResponse,
  ThreadId,
  type ToolIdentity,
  type TurnId
} from "../protocol/ChatProtocol.ts"
import { PermissionDecision, type PermissionRequest } from "../session/SessionRequests.ts"

const [TurnOrigin, , ChildOrigin] = RequestOrigin.members

const [ThreadScope, , AccountScope] = GrantScopes.members

const [PermissionBody] = RequestBody.members

export type PermissionBody = typeof PermissionBody.Type

const [Allow, Deny, Answer, PlanAccepted, PlanRejected, FormSubmitted, Declined] = RequestResponse.members

const allowOrDeny = Schema.Union([Allow, Deny])

const responsesFor = (body: RequestBody): Schema.Top =>
  Match.valueTags(body, {
    Permission: () => allowOrDeny,
    Question: () => Schema.Union([Answer, Declined]),
    Plan: () => Schema.Union([PlanAccepted, PlanRejected]),
    Form: () => Schema.Union([FormSubmitted, Declined]),
    SignIn: () => Declined,
    Secret: () => Declined,
    RouteChange: () => allowOrDeny
  })

const threadChoice: Choice = { id: ChoiceId.make("thread"), label: "Always allow in this thread" }

const accountChoice: Choice = { id: ChoiceId.make("account"), label: "Always allow" }

const isPersistent = Schema.is(PersistentThreadId)

const childThreadOf = (threadId: ThreadId, agentId: AgentId) =>
  Schema.decodeSync(ThreadId)(`agent:${agentId}:of:${threadId}`)

const originOf = (request: PermissionRequest, turnId: TurnId) =>
  request.agentId === undefined
    ? TurnOrigin.make({ turnId })
    : ChildOrigin.make({ childThreadId: childThreadOf(request.threadId, request.agentId), turnId })

const titleOf = (request: PermissionRequest, tool: ToolIdentity) =>
  request.title ?? `Allow ${request.displayName ?? tool.name}?`

export const ChatRequests = {
  idOf: (request: PermissionRequest) => RequestId.make(`permission:${request.toolCallId}`),

  rememberChoices: (threadId: ThreadId): ReadonlyArray<Choice> =>
    ThreadId.kind(threadId) === "ghost" ? [accountChoice] : [threadChoice, accountChoice],

  permission: (opened: {
    readonly request: PermissionRequest
    readonly turnId: TurnId
    readonly tool: ToolIdentity
    readonly toolDefinitionHash: string
    readonly at: DateTime.Utc
  }): Request => ({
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
      title: titleOf(opened.request, opened.tool),
      ...(opened.request.description === undefined ? {} : { description: opened.request.description }),
      input: opened.request.input,
      ...(opened.request.decisionReason === undefined ? {} : { reason: opened.request.decisionReason }),
      rememberChoices: ChatRequests.rememberChoices(opened.request.threadId),
      defaultToDeny: opened.request.defaultToNo,
      editableInput: false
    })
  }),

  isPermission: Schema.is(PermissionBody),

  fits: (body: RequestBody, response: RequestResponse): boolean => Schema.is(responsesFor(body))(response),

  rememberedChoice: (response: RequestResponse): Option.Option<ChoiceId> =>
    Match.value(response).pipe(
      Match.tag("Allow", ({ remember }) => Option.fromNullishOr(remember)),
      Match.orElse(() => Option.none())
    ),

  expectedFor: (body: RequestBody): string => `a response to a ${body._tag} request`,

  decisionOf: (response: RequestResponse): PermissionDecision =>
    Match.value(response).pipe(
      Match.tag("Allow", ({ updatedInput }) =>
        PermissionDecision.cases.Allow.make(
          Schema.is(Schema.Record(Schema.String, Schema.Json))(updatedInput) ? { updatedInput } : {}
        )),
      Match.tag("Deny", ({ message, interrupt }) =>
        PermissionDecision.cases.Deny.make({ message: message ?? "The person denied this.", interrupt })),
      Match.orElse(() => PermissionDecision.cases.Deny.make({ message: "The person did not allow this.", interrupt: false }))
    ),

  grantScopeOf: (remember: ChoiceId, threadId: ThreadId): Option.Option<GrantScope> =>
    Match.value(remember).pipe(
      Match.when("account", () => Option.some(AccountScope.make({}))),
      Match.when("thread", () =>
        isPersistent(threadId) ? Option.some(ThreadScope.make({ threadId })) : Option.none()),
      Match.orElse(() => Option.none())
    )
}
