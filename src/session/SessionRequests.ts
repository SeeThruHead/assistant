import { Context, Effect, Layer, Schema } from "effect"
import { ThreadId } from "../thread/Thread.ts"

export const PermissionRequest = Schema.Struct({
  thread: ThreadId,
  toolName: Schema.String,
  toolUseId: Schema.String,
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
  AllowOnce: { updatedInput: Schema.optional(Schema.Record(Schema.String, Schema.Json)) },
  AllowAlways: { updatedInput: Schema.optional(Schema.Record(Schema.String, Schema.Json)) },
  Deny: { message: Schema.String, interrupt: Schema.Boolean }
})

export type PermissionDecision = typeof PermissionDecision.Type

export const ElicitationRequest = Schema.Struct({
  thread: ThreadId,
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

export class SessionRequests extends Context.Service<SessionRequests, {
  permission(request: PermissionRequest): Effect.Effect<PermissionDecision>
  elicitation(request: ElicitationRequest): Effect.Effect<ElicitationDecision>
}>()("sth-pocket/assistant/session/SessionRequests") {
  static readonly refuseAll = Layer.succeed(
    SessionRequests,
    SessionRequests.of({
      permission: () =>
        Effect.succeed(PermissionDecision.cases.Deny.make({ message: "No one is here to approve this.", interrupt: false })),
      elicitation: () => Effect.succeed(ElicitationDecision.cases.Decline.make({}))
    })
  )
}
