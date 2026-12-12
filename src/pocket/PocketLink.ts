import { type AgentRpcs, Conversation, Ids, type Push } from "@sth-pocket/protocol"
import { Context, Effect, Layer, Match, Option, Schedule, Stream } from "effect"
import type { AnswerPart } from "../answer/AnswerPart.ts"
import { Assistant } from "../assistant/Assistant.ts"
import { ConversationId, TurnId } from "../conversation/Conversation.ts"
import type { MessageToShane } from "../schedules/Schedules.ts"
import { PocketClient, PocketConfig } from "./PocketClient.ts"
import * as ProtocolAnswer from "./ProtocolAnswer.ts"
import { StableIds } from "./StableIds.ts"

type PushRequest = { readonly interruption: Push.Interruption; readonly sound: boolean }

const briefPush: PushRequest = { interruption: "active", sound: true }

const reconnectDelay = "5 seconds"

const turnText = (content: Conversation.TurnContent): string =>
  Match.valueTags(content, {
    text: ({ text }) => text,
    voiceNote: ({ transcript }) => (transcript.trim() === "" ? "(an empty voice note)" : transcript)
  })

const actionText = (action: Conversation.Reply["action"]): string =>
  Match.valueTags(action, {
    reply: ({ value }) => `tapped "${value}"`,
    approve: ({ toolCallId }) => `approved the tool call ${toolCallId}`,
    deny: ({ toolCallId }) => `denied the tool call ${toolCallId}`
  })

const replyPrompt = (reply: Conversation.Reply): string =>
  [
    `Shane ${actionText(reply.action)} on the view you showed him (node "${reply.nodeId}").`,
    ...(reply.input === undefined ? [] : [`He also wrote: ${reply.input}`]),
    "Act on it and answer him."
  ].join(" ")

const decisionPrompt = (decision: Conversation.ToolDecision): string =>
  [
    `Shane ${decision.verdict === "approve" ? "approved" : "denied"} the tool call ${decision.toolCallId} you asked about.`,
    ...(decision.reason === undefined ? [] : [`His reason: ${decision.reason}`]),
    decision.verdict === "approve" ? "Go ahead and tell him how it went." : "Do not run it; tell him what you will do instead."
  ].join(" ")

export class PocketLink extends Context.Service<PocketLink, {
  readonly serve: Effect.Effect<never>
  send(message: MessageToShane): Effect.Effect<void>
}>()("sth-pocket/assistant/pocket/PocketLink") {
  static readonly layer = Layer.effect(
    PocketLink,
    Effect.gen(function*() {
      const pocket = yield* PocketClient
      const config = yield* PocketConfig
      const assistant = yield* Assistant
      const ids = yield* StableIds

      const idempotencyKey = (name: string) => ids.uuid(name).pipe(Effect.map((uuid) => Ids.IdempotencyKey.make(uuid)))

      const numbered = (turnId: Ids.TurnId) => ([part, index]: readonly [AnswerPart, number]) =>
        ids.uuid(`${turnId}/view/${index}`).pipe(
          Effect.map((uuid): ProtocolAnswer.NumberedPart => ({ part, viewId: Ids.ViewId.make(uuid) }))
        )

      const sendChunk = Effect.fnUntraced(function*(chunk: {
        readonly turnId: Ids.TurnId
        readonly messageId: Ids.MessageId
        readonly sequence: number
        readonly part: Conversation.AnswerPart
      }) {
        const key = yield* idempotencyKey(`${chunk.turnId}/chunk/${chunk.sequence}`)

        yield* pocket.SendAnswerPart({ ...chunk, idempotencyKey: key })
      })

      const answerTurn = Effect.fn("PocketLink.answerTurn")(function*(turn: Conversation.Turn) {
        const messageUuid = yield* ids.uuid(`${turn.id}/message`)
        const messageId = Ids.MessageId.make(messageUuid)
        const conversation = ConversationId.make(turn.threadId ?? turn.conversationId)

        yield* assistant.ask({ conversation, turn: { id: TurnId.make(turn.id), text: turnText(turn.content) } }).pipe(
          Stream.zipWithIndex,
          Stream.mapEffect(numbered(turn.id)),
          Stream.mapAccum(ProtocolAnswer.start, ProtocolAnswer.step, { onHalt: ProtocolAnswer.finish }),
          Stream.zipWithIndex,
          Stream.runForEach(([part, sequence]) => sendChunk({ turnId: turn.id, messageId, sequence, part }))
        )
      }, Effect.catchTag(["TurnNotFound", "UnknownAgent"], (error) => Effect.logWarning("The server refused the answer", error)))

      const openMessage = Effect.fn("PocketLink.openMessage")(function*(request: {
        readonly key: string
        readonly conversationId: Ids.ConversationId | undefined
        readonly threadId: Ids.ThreadId | undefined
        readonly title: string
        readonly parts: ReadonlyArray<AnswerPart>
        readonly push: PushRequest | undefined
      }) {
        const key = yield* idempotencyKey(request.key)
        const viewUuid = yield* ids.uuid(`${request.key}/view`)
        const view = ProtocolAnswer.lastView(request.parts)
        const message: typeof AgentRpcs.OutgoingMessage.Type = {
          idempotencyKey: key,
          agentId: config.agentId,
          ...(request.conversationId === undefined ? {} : { conversationId: request.conversationId }),
          ...(request.threadId === undefined ? {} : { threadId: request.threadId }),
          title: request.title,
          body: ProtocolAnswer.bodyOf(request.parts),
          ...Option.match(view, { onNone: () => ({}), onSome: (shown) => ({ view: { viewId: Ids.ViewId.make(viewUuid), view: shown } }) }),
          ...(request.push === undefined ? {} : { push: request.push })
        }

        yield* pocket.OpenMessage(message)
      }, Effect.catchTag(["ConversationNotFound", "UnknownAgent"], (error) => Effect.logWarning("The server refused the message", error)))

      const answerAction = Effect.fn("PocketLink.answerAction")(function*(request: {
        readonly key: Ids.IdempotencyKey
        readonly conversationId: Ids.ConversationId
        readonly threadId: Ids.ThreadId | undefined
        readonly prompt: string
      }) {
        const turnUuid = yield* ids.uuid(`reply/${request.key}`)
        const conversation = ConversationId.make(request.threadId ?? request.conversationId)
        const turn = { id: TurnId.make(turnUuid), text: request.prompt }
        const parts = yield* Stream.runCollect(assistant.ask({ conversation, turn }))

        yield* openMessage({
          key: `${turnUuid}/message`,
          conversationId: request.conversationId,
          threadId: request.threadId,
          title: "Reply",
          parts,
          push: undefined
        })
      })

      const handle = (delivery: Conversation.Delivery) =>
        Match.valueTags(delivery, {
          turn: ({ turn }) => answerTurn(turn),
          reply: ({ reply, threadId }) =>
            answerAction({ key: reply.idempotencyKey, conversationId: reply.conversationId, threadId, prompt: replyPrompt(reply) }),
          toolDecision: ({ decision, threadId }) =>
            answerAction({
              key: decision.idempotencyKey,
              conversationId: decision.conversationId,
              threadId,
              prompt: decisionPrompt(decision)
            }),
          activityEnded: ({ activityId, reason }) => Effect.logInfo("A Live Activity ended", { activityId, reason })
        }).pipe(Effect.andThen(pocket.Acknowledge({ agentId: config.agentId, deliveryId: delivery.deliveryId })))

      const serve = pocket.Connect({ agentId: config.agentId }).pipe(
        Stream.runForEach(handle),
        Effect.catchCause((cause) => Effect.logWarning("The pocket connection dropped", cause)),
        Effect.andThen(Effect.sleep(reconnectDelay)),
        Effect.forever
      )

      const send = (message: MessageToShane) =>
        openMessage({ key: `schedule/${message.turn}`, conversationId: undefined, threadId: undefined, title: message.title, parts: message.parts, push: briefPush }).pipe(
          Effect.retry({ schedule: Schedule.spaced("30 seconds"), times: 20 }),
          Effect.catchCause((cause) => Effect.logError("Could not send a scheduled message to the pocket server", cause)),
          Effect.withSpan("PocketLink.send")
        )

      return PocketLink.of({ serve, send })
    })
  )
}
