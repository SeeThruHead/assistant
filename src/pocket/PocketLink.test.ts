import { assert, describe, it } from "@effect/vitest"
import { Activity, AgentRpcs, Conversation, Ids, ViewTree } from "@sth-pocket/protocol"
import { Array, Deferred, Effect, Fiber, Layer, Redacted, Ref, Stream } from "effect"
import { RpcTest } from "effect/rpc"
import { AnswerPart } from "../answer/AnswerPart.ts"
import { Assistant } from "../assistant/Assistant.ts"
import { PocketClient, PocketConfig } from "./PocketClient.ts"
import { PocketLink } from "./PocketLink.ts"
import { StableIds } from "./StableIds.ts"

const assistantId = Ids.AgentId.make("assistant")

const conversationId = Ids.ConversationId.make("6f1c3c2e-6b7a-4d2e-9a51-1d6f3c9b2a10")

const tripThread = Ids.ThreadId.make("77777777-7777-4777-8777-777777777777")

const messageId = Ids.MessageId.make("88888888-8888-4888-8888-888888888888")

const sentAt = Ids.EpochMillis.make(1_765_500_000_000)

const reply = Conversation.ReplyDelivery.make({
  deliveryId: Ids.DeliveryId.make("11111111-1111-4111-8111-111111111111"),
  threadId: tripThread,
  reply: {
    idempotencyKey: Ids.IdempotencyKey.make("22222222-2222-4222-8222-222222222222"),
    conversationId,
    messageId,
    viewId: Ids.ViewId.make("33333333-3333-4333-8333-333333333333"),
    nodeId: Ids.NodeId.make("note"),
    action: ViewTree.ReplyAction.make({ value: "note" }),
    input: "after 6pm",
    sentAt
  }
})

const decision = Conversation.ToolDecisionDelivery.make({
  deliveryId: Ids.DeliveryId.make("44444444-4444-4444-8444-444444444444"),
  decision: {
    idempotencyKey: Ids.IdempotencyKey.make("55555555-5555-4555-8555-555555555555"),
    conversationId,
    messageId,
    toolCallId: Ids.ToolCallId.make("deploy-1"),
    verdict: "deny",
    sentAt
  }
})

const activityEnded = Conversation.ActivityEndedDelivery.make({
  deliveryId: Ids.DeliveryId.make("66666666-6666-4666-8666-666666666666"),
  activityId: Ids.ActivityId.make("99999999-9999-4999-8999-999999999999"),
  reason: "dismissed",
  state: Activity.CountdownState.make({ title: "Leave for the airport", target: sentAt }),
  endedAt: sentAt
})

type Seen = {
  readonly asked: ReadonlyArray<{ readonly conversation: string; readonly text: string }>
  readonly opened: ReadonlyArray<typeof AgentRpcs.OutgoingMessage.Type>
  readonly acknowledged: ReadonlyArray<Ids.DeliveryId>
}

const runDeliveries = (deliveries: ReadonlyArray<Conversation.Delivery>) =>
  Effect.gen(function*() {
    const seen = yield* Ref.make<Seen>({ asked: [], opened: [], acknowledged: [] })
    const allAcknowledged = yield* Deferred.make<void>()

    const acknowledge = (ack: typeof AgentRpcs.DeliveryAck.Type) =>
      Effect.gen(function*() {
        const after = yield* Ref.updateAndGet(seen, (now) => ({ ...now, acknowledged: Array.append(now.acknowledged, ack.deliveryId) }))

        if (after.acknowledged.length === deliveries.length) yield* Deferred.succeed(allAcknowledged, undefined)
      })

    const server = AgentRpcs.AgentRpcs.toLayer({
      Connect: () => Stream.concat(Stream.fromIterable(deliveries), Stream.never),
      Acknowledge: acknowledge,
      SendAnswerPart: () => Effect.succeed({ status: "accepted" as const }),
      OpenMessage: (message) =>
        Ref.update(seen, (now) => ({ ...now, opened: Array.append(now.opened, message) })).pipe(
          Effect.as({ messageId, conversationId, status: "accepted" as const })
        ),
      StartActivity: () => Effect.die("the assistant does not start Live Activities yet"),
      UpdateActivity: () => Effect.die("the assistant does not update Live Activities yet"),
      EndActivity: () => Effect.die("the assistant does not end Live Activities yet")
    })

    const pocket = Layer.effect(PocketClient, RpcTest.makeClient(AgentRpcs.AgentRpcs)).pipe(Layer.provide(server))

    const assistant = Layer.mock(Assistant)({
      ask: ({ conversation, turn }) =>
        Stream.fromEffect(
          Ref.update(seen, (now) => ({ ...now, asked: Array.append(now.asked, { conversation, text: turn.text }) }))
        ).pipe(Stream.as(AnswerPart.cases.TextDelta.make({ text: "Done." })))
    })

    const config = Layer.succeed(PocketConfig, PocketConfig.of({ url: "ws://unused", agentId: assistantId, token: Redacted.make("x") }))

    const link = PocketLink.layer.pipe(Layer.provide([pocket, assistant, config, StableIds.layer]))

    const serving = yield* PocketLink.use((pocketLink) => pocketLink.serve).pipe(Effect.provide(link), Effect.forkChild)

    yield* Deferred.await(allAcknowledged)
    yield* Fiber.interrupt(serving)

    return yield* Ref.get(seen)
  })

describe("PocketLink", () => {
  it.live("a reply in a topic thread is answered in that thread's session and the answer lands in the thread", () =>
    Effect.gen(function*() {
      const seen = yield* runDeliveries([reply])

      assert.deepStrictEqual(seen.asked.map((asked) => asked.conversation), [tripThread])
      assert.include(seen.asked[0]?.text ?? "", "after 6pm")
      assert.deepStrictEqual(seen.opened.map((message) => message.threadId), [tripThread])
      assert.deepStrictEqual(seen.acknowledged, [reply.deliveryId])
    }))

  it.live("a denied tool call is asked in the main conversation's session as a decision, then acknowledged", () =>
    Effect.gen(function*() {
      const seen = yield* runDeliveries([decision])

      assert.deepStrictEqual(seen.asked.map((asked) => asked.conversation), [conversationId])
      assert.include(seen.asked[0]?.text ?? "", "denied the tool call deploy-1")
      assert.deepStrictEqual(seen.acknowledged, [decision.deliveryId])
    }))

  it.live("an ended Live Activity is acknowledged without asking the assistant anything", () =>
    Effect.gen(function*() {
      const seen = yield* runDeliveries([activityEnded])

      assert.deepStrictEqual(seen.asked, [])
      assert.deepStrictEqual(seen.opened, [])
      assert.deepStrictEqual(seen.acknowledged, [activityEnded.deliveryId])
    }))
})
