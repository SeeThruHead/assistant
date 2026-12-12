import { Ids, MessagePart, ThreadId } from "@chat-primitives/core/protocol"
import { Context, Effect, Layer, Option, Schema, Stream } from "effect"
import { SecureRandom } from "effect/crypto"
import { AssistantConfig } from "../config/AssistantConfig.ts"
import type { SessionId } from "../conversation/Conversation.ts"
import { SessionRequests } from "../session/SessionRequests.ts"
import { SessionStart } from "../session/SessionStart.ts"
import { ThreadSessions } from "../session/ThreadSessions.ts"
import { AgentOptions } from "./AgentOptions.ts"
import { type AgentEvent, SdkMessage } from "./SdkMessage.ts"

export class AgentFailed extends Schema.TaggedError<AgentFailed>()("AgentFailed", {
  message: Schema.String
}) {}

const decodeClientMessageId = Schema.decodeUnknownEffect(Ids.ClientMessageId)

const [TextPart] = MessagePart.UserPart.members

const startFrom = (session: Option.Option<SessionId>) =>
  Option.match(session, {
    onNone: () => SessionStart.cases.Fresh.make({}),
    onSome: (resumed) => SessionStart.cases.Resume.make({ session: resumed })
  })

export class Agent extends Context.Service<Agent, {
  answer(request: {
    readonly threadId: ThreadId.ThreadId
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

      const turnFrames = Effect.fnUntraced(function*(request: AnswerRequest) {
        const session = yield* sessions.session({
          threadId: request.threadId,
          start: startFrom(request.session),
          newSessionOptions: () => AgentOptions.of(config),
          environment: {},
          requests: SessionRequests.unattended
        })
        const uuid = yield* random.uuidV4()
        const message = yield* Effect.orDie(decodeClientMessageId(uuid))

        return session.turn({ message, parts: [TextPart.make({ type: "text", text: request.prompt })] })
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
