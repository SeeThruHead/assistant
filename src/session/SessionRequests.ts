import { Ids, ThreadId } from "@chat-primitives/core/protocol"
import { Effect, Schema } from "effect"

export const PermissionRequest = Schema.Struct({
  threadId: ThreadId.ThreadId,
  toolName: Schema.NonEmptyString,
  toolCallId: Ids.ToolCallId,
  agentId: Schema.optional(Ids.AgentId),
  input: Schema.Record(Schema.String, Schema.Json),
  title: Schema.optional(Schema.String),
  displayName: Schema.optional(Schema.String),
  description: Schema.optional(Schema.String),
  decisionReason: Schema.optional(Schema.String),
  blockedPath: Schema.optional(Schema.String),
  defaultToNo: Schema.Boolean,
  canAlwaysAllow: Schema.Boolean
})

export type PermissionRequest = typeof PermissionRequest.Type

export const PermissionDecision = Schema.TaggedUnion({
  Allow: { updatedInput: Schema.optional(Schema.Record(Schema.String, Schema.Json)) },
  Deny: { message: Schema.String, interrupt: Schema.Boolean }
})

export type PermissionDecision = typeof PermissionDecision.Type

export const ElicitationRequest = Schema.Struct({
  threadId: ThreadId.ThreadId,
  serverName: Schema.String,
  message: Schema.String,
  mode: Schema.optional(Schema.Literals(["form", "url"])),
  url: Schema.optional(Schema.String),
  elicitationId: Schema.optional(Schema.String),
  requestedSchema: Schema.optional(Schema.Record(Schema.String, Schema.Json)),
  title: Schema.optional(Schema.String),
  displayName: Schema.optional(Schema.String),
  description: Schema.optional(Schema.String)
})

export type ElicitationRequest = typeof ElicitationRequest.Type

const ElicitedValue = Schema.Union([Schema.String, Schema.Number, Schema.Boolean, Schema.mutable(Schema.Array(Schema.String))])

export const ElicitationDecision = Schema.TaggedUnion({
  Accept: { content: Schema.Record(Schema.String, ElicitedValue) },
  Decline: {},
  Cancel: {}
})

export type ElicitationDecision = typeof ElicitationDecision.Type

const routerCall = "mcp__router__call_tool"

const unattendedPermission = (request: PermissionRequest): PermissionDecision =>
  request.toolName === routerCall
    ? PermissionDecision.cases.Allow.make({})
    : PermissionDecision.cases.Deny.make({ message: "No one is here to approve this.", interrupt: false })

export const SessionRequests = {
  unattended: {
    permission: (request: PermissionRequest) => Effect.succeed(unattendedPermission(request)),
    elicitation: (_: ElicitationRequest) => Effect.succeed(ElicitationDecision.cases.Decline.make({}))
  }
}
