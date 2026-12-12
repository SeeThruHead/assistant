import type { Options } from "@anthropic-ai/claude-agent-sdk"
import { Context, Effect, Layer, Option, Redacted, Schema, Stream } from "effect"
import { AssistantConfig } from "../config/AssistantConfig.ts"
import type { SessionId } from "../conversation/Conversation.ts"
import { ClaudeSdk } from "./ClaudeSdk.ts"
import { type AgentEvent, SdkMessage } from "./SdkMessage.ts"
import { ShowView } from "./ShowView.ts"
import { systemPrompt } from "./systemPrompt.ts"

export class AgentFailed extends Schema.TaggedError<AgentFailed>()("AgentFailed", {
  message: Schema.String
}) {}

const codeModeTools = ["Bash", "Read", "Write", "Edit", "Glob", "Grep"]

export class Agent extends Context.Service<Agent, {
  answer(request: {
    readonly prompt: string
    readonly session: Option.Option<SessionId>
  }): Stream.Stream<AgentEvent, AgentFailed>
}>()("sth-pocket/assistant/agent/Agent") {
  static readonly layer = Layer.effect(
    Agent,
    Effect.gen(function*() {
      const sdk = yield* ClaudeSdk
      const config = yield* AssistantConfig

      const optionsFor = (session: Option.Option<SessionId>): Options => ({
        model: config.model,
        systemPrompt,
        cwd: config.workDirectory,
        settingSources: [],
        strictMcpConfig: true,
        includePartialMessages: true,
        tools: codeModeTools,
        allowedTools: [...codeModeTools, "mcp__router", `mcp__${ShowView.serverName}`],
        permissionMode: "dontAsk",
        sandbox: { enabled: true, autoAllowBashIfSandboxed: true },
        mcpServersDelivery: "initialize",
        mcpServers: {
          router: {
            type: "http",
            url: config.router.url,
            headers: { Authorization: `Bearer ${Redacted.value(config.router.token)}` }
          },
          [ShowView.serverName]: ShowView.server()
        },
        ...Option.match(session, { onNone: () => ({}), onSome: (resume) => ({ resume }) })
      })

      const answer = (request: { readonly prompt: string; readonly session: Option.Option<SessionId> }) =>
        sdk.query({ prompt: request.prompt, options: optionsFor(request.session) }).pipe(
          Stream.mapAccum(SdkMessage.noOpenToolCalls, SdkMessage.toAgentEvents),
          Stream.mapError((error) => new AgentFailed({ message: `The Claude Agent SDK failed: ${error.cause}` }))
        )

      return Agent.of({ answer })
    })
  )
}
