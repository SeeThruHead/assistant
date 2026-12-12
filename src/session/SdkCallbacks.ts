import type {
  CanUseTool,
  ElicitationResult,
  OnElicitation,
  PermissionResult,
  PermissionUpdate
} from "@anthropic-ai/claude-agent-sdk"
import { Array, type Context, Effect, Exit, Schema } from "effect"
import type { ThreadId } from "../thread/Thread.ts"
import {
  ElicitationDecision,
  ElicitationRequest,
  PermissionDecision,
  PermissionRequest,
  type SessionRequests
} from "./SessionRequests.ts"

type Requests = SessionRequests["Service"]

type PermissionPrompt = Parameters<CanUseTool>[2]

const decodePermission = Schema.decodeUnknownEffect(PermissionRequest)

const decodeElicitation = Schema.decodeUnknownEffect(ElicitationRequest)

const withdrawnPermission: PermissionResult = { behavior: "deny", message: "The request was withdrawn." }

const unreadablePermission: PermissionResult = { behavior: "deny", message: "The assistant could not read this request." }

const withdrawnElicitation: ElicitationResult = { action: "cancel" }

const offersAlwaysAllow = (prompt: PermissionPrompt) =>
  Array.isArrayNonEmpty(prompt.suggestions ?? []) && prompt.suppressAlwaysAllowRule !== true

const permissionResult = (suggestions: Array<PermissionUpdate> | undefined) => (decision: PermissionDecision): PermissionResult =>
  PermissionDecision.match(decision, {
    AllowOnce: ({ updatedInput }): PermissionResult => ({
      behavior: "allow",
      ...(updatedInput === undefined ? {} : { updatedInput })
    }),
    AllowAlways: ({ updatedInput }): PermissionResult => ({
      behavior: "allow",
      ...(updatedInput === undefined ? {} : { updatedInput }),
      ...(suggestions === undefined ? {} : { updatedPermissions: suggestions })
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
    readonly thread: ThreadId
    readonly requests: Requests
    readonly context: Context.Context<never>
  }): { readonly canUseTool: CanUseTool; readonly onElicitation: OnElicitation } => {
    const run = Effect.runPromiseExitWith(bridge.context)

    const askPermission = Effect.fnUntraced(function*(toolName: string, input: Record<string, unknown>, prompt: PermissionPrompt) {
      const request = yield* decodePermission({
        thread: bridge.thread,
        toolName,
        toolUseId: prompt.toolUseID,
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

      return permissionResult(prompt.suggestions)(decision)
    }, Effect.catchTag("SchemaError", (error) => Effect.as(Effect.logWarning("Unreadable permission request", error), unreadablePermission)))

    const askElicitation = Effect.fnUntraced(function*(request: Parameters<OnElicitation>[0]) {
      const decoded = yield* decodeElicitation({ ...request, thread: bridge.thread })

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
