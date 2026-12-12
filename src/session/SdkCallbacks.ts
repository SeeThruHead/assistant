import { ThreadId } from "@chat-primitives/core/protocol"
import type { CanUseTool, ElicitationResult, OnElicitation, PermissionResult } from "@anthropic-ai/claude-agent-sdk"
import { Array, type Context, Effect, Exit, Schema } from "effect"
import {
  ElicitationDecision,
  ElicitationRequest,
  PermissionDecision,
  PermissionRequest
} from "./SessionRequests.ts"

type PermissionPrompt = Parameters<CanUseTool>[2]

const decodePermission = Schema.decodeUnknownEffect(PermissionRequest)

const decodeElicitation = Schema.decodeUnknownEffect(ElicitationRequest)

const withdrawnPermission: PermissionResult = { behavior: "deny", message: "The request was withdrawn." }

const unreadablePermission: PermissionResult = { behavior: "deny", message: "The assistant could not read this request." }

const withdrawnElicitation: ElicitationResult = { action: "cancel" }

const offersAlwaysAllow = (prompt: PermissionPrompt) =>
  Array.isArrayNonEmpty(prompt.suggestions ?? []) && prompt.suppressAlwaysAllowRule !== true

const permissionResult = (decision: PermissionDecision): PermissionResult =>
  PermissionDecision.match(decision, {
    Allow: ({ updatedInput }): PermissionResult => ({
      behavior: "allow",
      ...(updatedInput === undefined ? {} : { updatedInput })
    }),
    Deny: ({ message, interrupt }): PermissionResult => ({ behavior: "deny", message, interrupt })
  })

const elicitationResult = (decision: ElicitationDecision): ElicitationResult =>
  ElicitationDecision.match(decision, {
    Accept: ({ content }): ElicitationResult => ({ action: "accept", content: { ...content } }),
    Decline: (): ElicitationResult => ({ action: "decline" }),
    Cancel: (): ElicitationResult => ({ action: "cancel" })
  })

const settled = <A>(withdrawn: A) => (exit: Exit.Exit<A>): A =>
  Exit.match(exit, { onSuccess: (answer) => answer, onFailure: () => withdrawn })

export const SdkCallbacks = {
  of: (bridge: {
    readonly threadId: ThreadId.ThreadId
    readonly requests: {
      permission(request: PermissionRequest): Effect.Effect<PermissionDecision>
      elicitation(request: ElicitationRequest): Effect.Effect<ElicitationDecision>
    }
    readonly context: Context.Context<never>
  }): { readonly canUseTool: CanUseTool; readonly onElicitation: OnElicitation } => {
    const run = Effect.runPromiseExitWith(bridge.context)

    const askPermission = Effect.fnUntraced(function*(toolName: string, input: Record<string, unknown>, prompt: PermissionPrompt) {
      const request = yield* decodePermission({
        threadId: bridge.threadId,
        toolName,
        toolCallId: prompt.toolUseID,
        agentId: prompt.agentID,
        input,
        title: prompt.title,
        displayName: prompt.displayName,
        description: prompt.description,
        decisionReason: prompt.decisionReason,
        blockedPath: prompt.blockedPath,
        defaultToNo: prompt.defaultToNo === true,
        canAlwaysAllow: offersAlwaysAllow(prompt)
      })

      const decision = yield* bridge.requests.permission(request)

      return permissionResult(decision)
    }, Effect.catchTag("SchemaError", (error) => Effect.as(Effect.logWarning("Unreadable permission request", error), unreadablePermission)))

    const askElicitation = Effect.fnUntraced(function*(request: Parameters<OnElicitation>[0]) {
      const decoded = yield* decodeElicitation({ ...request, threadId: bridge.threadId })

      const decision = yield* bridge.requests.elicitation(decoded)

      return elicitationResult(decision)
    }, Effect.catchTag("SchemaError", (error) => Effect.as(Effect.logWarning("Unreadable elicitation", error), withdrawnElicitation)))

    return {
      canUseTool: (toolName, input, prompt) =>
        run(askPermission(toolName, input, prompt), { signal: prompt.signal }).then(settled<PermissionResult>(withdrawnPermission)),

      onElicitation: (request, options) =>
        run(askElicitation(request), { signal: options.signal }).then(settled<ElicitationResult>(withdrawnElicitation))
    }
  }
}
