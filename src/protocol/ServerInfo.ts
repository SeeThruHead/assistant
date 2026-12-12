import { Schema } from "effect"
import { Cost } from "./Cost.ts"
import { MessageId, RequestId } from "./Ids.ts"
import { PrivacyFloor, Processing } from "./Processing.ts"
import { ThreadId } from "./ThreadId.ts"
import { RedactionPoint } from "./ThreadMeta.ts"

export const RequestKind = Schema.Literals([
  "Permission",
  "Question",
  "Plan",
  "Form",
  "SignIn",
  "Secret",
  "RouteChange"
])

export const GhostBranching = Schema.Literals(["refused", "full"])

export type GhostBranching = typeof GhostBranching.Type

export const ServerInfo = Schema.Struct({
  protocol: Schema.Literal("chat-primitives/2"),
  capabilities: Schema.Struct({
    ghostThreads: Schema.Boolean,
    ghostBranching: GhostBranching,
    search: Schema.Boolean,
    importArchive: Schema.Boolean,
    preflight: Schema.Boolean,
    grants: Schema.Boolean,
    cryptoShred: Schema.Boolean,
    approvalAuthority: Schema.Boolean
  }),
  defaults: Schema.Struct({
    stopCascade: Schema.Literals(["children", "none"]),
    redaction: RedactionPoint,
    privacyFloor: PrivacyFloor,
    voiceChannelKinds: Schema.Array(RequestKind)
  }),
  limits: Schema.Struct({ maxUploadBytes: Schema.Natural, chunkSize: Schema.Natural })
})

export type ServerInfo = typeof ServerInfo.Type

export const Preflight = Schema.Struct({
  inputTokens: Schema.Natural,
  contextWindow: Schema.Natural,
  cost: Schema.optionalKey(Cost),
  processing: Processing,
  manifest: Schema.Array(
    Schema.Struct({
      kind: Schema.Literals(["message", "file", "instructions", "tool-definitions", "memory", "app-context"]),
      label: Schema.String,
      tokens: Schema.Natural
    })
  )
})

export const DeepLink = Schema.Struct({
  threadId: ThreadId,
  messageId: Schema.optionalKey(MessageId),
  requestId: Schema.optionalKey(RequestId)
})
