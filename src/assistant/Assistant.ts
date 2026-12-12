import { ThreadId } from "@chat-primitives/core/protocol"
import { Cause, Context, Duration, Effect, Layer, Queue, RcMap, Result, Stream } from "effect"
import { AnswerPart } from "../answer/AnswerPart.ts"
import { Agent } from "../agent/Agent.ts"
import { AgentEvent } from "../agent/SdkMessage.ts"
import type { ConversationId, Turn, TurnId } from "../conversation/Conversation.ts"
import { ConversationEvent } from "../conversation/ConversationEvent.ts"
import { ConversationLog, type ConversationLogError } from "../conversation/ConversationLog.ts"
import { TurnHistory } from "../conversation/TurnHistory.ts"

type PendingTurn = {
  readonly turn: Turn
  readonly answer: Queue.Queue<AnswerPart, Cause.Done>
}

const partOf = (event: AgentEvent) =>
  AgentEvent.$match(event, {
    SessionStarted: () => Result.fail(event),
    Answered: ({ part }) => Result.succeed(part)
  })

const agentFailed = (failure: { readonly message: string }) =>
  Stream.make(AgentEvent.Answered({ part: AnswerPart.cases.Failed.make({ message: failure.message }) }))

const logUnwritable = (error: ConversationLogError) =>
  Stream.make(AnswerPart.cases.Failed.make({ message: `The conversation log could not be written: ${error.cause}` }))

const answerBroke = (defect: unknown) =>
  Stream.make(AnswerPart.cases.Failed.make({ message: `The answer broke unexpectedly: ${defect}` }))

export class Assistant extends Context.Service<Assistant, {
  ask(request: { readonly conversation: ConversationId; readonly turn: Turn }): Stream.Stream<AnswerPart>
  readonly resumeUnfinished: Effect.Effect<void>
}>()("sth-pocket/assistant/assistant/Assistant") {
  static readonly layer = Layer.effect(
    Assistant,
    Effect.gen(function*() {
      const agent = yield* Agent
      const log = yield* ConversationLog

      const recordAgentEvent = (conversation: ConversationId, turn: TurnId) => (event: AgentEvent) =>
        log.append({
          conversation,
          event: AgentEvent.$match(event, {
            SessionStarted: ({ sessionId }) => ConversationEvent.cases.SessionStarted.make({ sessionId }),
            Answered: ({ part }) => ConversationEvent.cases.PartAnswered.make({ turnId: turn, part })
          })
        })

      const answerFresh = (conversation: ConversationId, turn: Turn) =>
        Stream.unwrap(Effect.gen(function*() {
          yield* log.append({ conversation, event: ConversationEvent.cases.TurnAsked.make({ turn }) })

          const session = yield* log.sessionOf(conversation)

          const turnEnded = log.append({ conversation, event: ConversationEvent.cases.TurnEnded.make({ turnId: turn.id }) })

          return agent.answer({ threadId: ThreadId.PersistentThreadId.make(conversation), prompt: turn.text, session }).pipe(
            Stream.catch(agentFailed),
            Stream.tap(recordAgentEvent(conversation, turn.id)),
            Stream.filterMap(partOf),
            Stream.concat(Stream.fromEffectDrain(turnEnded))
          )
        }))

      const answerTurn = (conversation: ConversationId, turn: Turn) =>
        Stream.unwrap(Effect.gen(function*() {
          const history = yield* log.historyOf(turn.id)

          return TurnHistory.$match(history, {
            Answered: ({ parts }) => Stream.fromIterable(parts),
            Unasked: () => answerFresh(conversation, turn),
            Unfinished: () => answerFresh(conversation, turn),
            Failed: () => answerFresh(conversation, turn)
          })
        })).pipe(
          Stream.catch(logUnwritable),
          Stream.catchDefect(answerBroke)
        )

      const conversations = yield* RcMap.make({
        lookup: (conversation: ConversationId) =>
          Effect.gen(function*() {
            const inbox = yield* Queue.unbounded<PendingTurn>()

            yield* Stream.fromQueue(inbox).pipe(
              Stream.runForEach((pending) => Stream.runIntoQueue(answerTurn(conversation, pending.turn), pending.answer)),
              Effect.forkScoped
            )

            return inbox
          }),
        idleTimeToLive: Duration.infinity
      })

      const ask = (request: { readonly conversation: ConversationId; readonly turn: Turn }) =>
        Stream.unwrap(Effect.gen(function*() {
          const inbox = yield* RcMap.get(conversations, request.conversation)
          const answer = yield* Queue.unbounded<AnswerPart, Cause.Done>()

          yield* Queue.offer(inbox, { turn: request.turn, answer })

          return Stream.fromQueue(answer)
        }))

      const resumeUnfinished = Effect.gen(function*() {
        const unfinished = yield* log.unfinishedTurns

        yield* Effect.forEach(unfinished, (pending) => Stream.runDrain(ask(pending)), {
          concurrency: "unbounded",
          discard: true
        })
      }).pipe(
        Effect.catch((error) => Effect.logError("Could not read unfinished turns", error.cause)),
        Effect.withSpan("Assistant.resumeUnfinished")
      )

      return Assistant.of({ ask, resumeUnfinished })
    })
  )
}
