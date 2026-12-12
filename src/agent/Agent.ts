import type { Options } from "@anthropic-ai/claude-agent-sdk"
import { Context, Effect, Layer, Option, Redacted, Schema, Stream } from "effect"
import { SecureRandom } from "effect/crypto"
import { AssistantConfig } from "../config/AssistantConfig.ts"
import type { SessionId } from "../conversation/Conversation.ts"
import { SessionStart } from "../session/SessionStart.ts"
import { ThreadSessions } from "../session/ThreadSessions.ts"
import { MessageId, type ThreadId } from "../thread/Thread.ts"
import { type AgentEvent, SdkMessage } from "./SdkMessage.ts"
import { ShowView } from "./ShowView.ts"
import { systemPrompt } from "./systemPrompt.ts"

export class AgentFailed extends Schema.TaggedError<AgentFailed>()("AgentFailed", {
  message: Schema.String
}) {}

const codeModeTools = ["Bash", "Read", "Write", "Edit", "Glob", "Grep"]

const decodeMessageId = Schema.decodeUnknownEffect(MessageId)

const startFrom = (session: Option.Option<SessionId>) =>
  Option.match(session, {
    onNone: () => SessionStart.cases.Fresh.make({}),
    onSome: (resumed) => SessionStart.cases.Resume.make({ session: resumed })
  })

export class Agent extends Context.Service<Agent, {
  answer(request: {
    readonly thread: ThreadId
    readonly prompt: string
    readonly session: Option.Option<SessionId>
  }): Stream.Stream<AgentEvent, AgentFailed>
}>()("sth-pocket/assistant/agent/Agent") {
  static readonly layer = Layer.effect(
    Agent,
    Effect.gen(function*() {
      const sessions = yield* ThreadSessions
      const config = yield* AssistantConfig
      const random = yield* SecureRandom.SecureRandom

      const sessionOptions = (): Options => ({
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
        }
      })

      const turnFrames = Effect.fnUntraced(function*(request: AnswerRequest) {
        const session = yield* sessions.session({
          thread: request.thread,
          start: startFrom(request.session),
          newSessionOptions: sessionOptions
        })
        const uuid = yield* random.uuidV4()
        const message = yield* Effect.orDie(decodeMessageId(uuid))

        return session.turn({ message, text: request.prompt })
      })

      const answer = (request: AnswerRequest) =>
        Stream.unwrap(turnFrames(request)).pipe(
          Stream.mapAccum(SdkMessage.noOpenToolCalls, SdkMessage.toAgentEvents),
          Stream.mapError((error) => new AgentFailed({ message: `The Claude Agent SDK failed: ${error.cause}` }))
        )

      return Agent.of({ answer })
    })
  )
}

type AnswerRequest = Parameters<Agent["Service"]["answer"]>[0]
