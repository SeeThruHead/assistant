import { Actor, Conversation, Ids, Message, Requests, Run, ThreadEvent, ThreadId } from "@chat-primitives/core/protocol"
import { Array, DateTime, Match, Schema } from "effect"
import { Response } from "effect/ai"

const Slot = Schema.Int.check(Schema.isBetween({ minimum: 0, maximum: 4 }))

const Tokens = Schema.Int.check(Schema.isBetween({ minimum: 0, maximum: 50 }))

export const LogStep = Schema.Union([
  Schema.TaggedStruct("Settle", { slot: Slot, parent: Schema.NullOr(Slot), turn: Schema.NullOr(Slot), text: Schema.String }),
  Schema.TaggedStruct("Retract", { slot: Slot }),
  Schema.TaggedStruct("Select", { slot: Slot }),
  Schema.TaggedStruct("Preview", { slot: Slot, turn: Slot }),
  Schema.TaggedStruct("Stream", { slot: Slot, text: Schema.String }),
  Schema.TaggedStruct("Drop", { slot: Slot }),
  Schema.TaggedStruct("Start", { turn: Slot, answers: Slot }),
  Schema.TaggedStruct("End", { turn: Slot, tokens: Tokens }),
  Schema.TaggedStruct("Steer", { turn: Slot, slot: Slot }),
  Schema.TaggedStruct("Queue", { held: Schema.Boolean }),
  Schema.TaggedStruct("Open", { request: Slot, turn: Slot }),
  Schema.TaggedStruct("Resolve", { request: Slot }),
  Schema.TaggedStruct("Withdraw", { request: Slot })
])

export type LogStep = typeof LogStep.Type

export const LogSteps = Schema.Array(LogStep).check(Schema.isMaxLength(30))

const epoch = DateTime.makeUnsafe(0)

const messageId = (slot: number) => Ids.MessageId.make(`message-${slot}`)

const steerId = (slot: number) => Ids.ClientMessageId.make(`00000000-0000-4000-8000-00000000000${slot}`)

const turnId = (slot: number) => Ids.TurnId.make(`turn-${slot}`)

const requestId = (slot: number) => Ids.RequestId.make(`request-${slot}`)

const [, AgentAuthor] = Message.Author.members

const [, , , , , , SystemInitiator] = Actor.Initiator.members

const [Completed] = Run.TurnOutcome.members

const [TurnOrigin] = Requests.RequestOrigin.members

const [, , PlanBody] = Requests.RequestBody.members

const [, , CompletedResolution] = Requests.Resolution.members

const agent = AgentAuthor.make({ agentId: Ids.AgentId.make("assistant") })

export const bodyOf = (step: LogStep): ThreadEvent.ThreadEventBody =>
  Match.valueTags(step, {
    Settle: ({ slot, parent, turn, text }) =>
      Conversation.MessageSettled.make({
        message: {
          id: messageId(slot),
          parentId: parent === null ? null : messageId(parent),
          turnId: turn === null ? null : turnId(turn),
          author: agent,
          parts: [{ type: "text", text }],
          createdAt: epoch,
          aborted: false
        }
      }),
    Retract: ({ slot }) => Conversation.MessagesRetracted.make({ messageIds: [messageId(slot)], reason: "superseded" }),
    Select: ({ slot }) => Conversation.BranchSelected.make({ leafId: messageId(slot), cause: "person" }),
    Preview: ({ slot, turn }) =>
      Run.PreviewStarted.make({ messageId: messageId(slot), turnId: turnId(turn), parentId: null, author: agent }),
    Stream: ({ slot, text }) =>
      Run.PreviewStreamed.make({ messageId: messageId(slot), part: Response.makePart("text-delta", { id: "text", delta: text }) }),
    Drop: ({ slot }) => Run.PreviewDropped.make({ messageIds: [messageId(slot)], reason: "discarded" }),
    Start: ({ turn, answers }) => Run.TurnStarted.make({ turnId: turnId(turn), answers: [messageId(answers)] }),
    End: ({ turn, tokens }) =>
      Run.TurnEnded.make({
        turnId: turnId(turn),
        outcome: Completed.make({}),
        usage: { inputTokens: tokens, outputTokens: tokens, cacheReadTokens: 0, cacheWriteTokens: 0 }
      }),
    Steer: ({ turn, slot }) => Run.TurnSteered.make({ turnId: turnId(turn), messageId: steerId(slot) }),
    Queue: ({ held }) => Run.QueueChanged.make({ items: [], held }),
    Open: ({ request, turn }) =>
      Requests.RequestOpened.make({
        request: {
          id: requestId(request),
          origin: TurnOrigin.make({ turnId: turnId(turn) }),
          anchor: { messageId: null, toolCallId: Ids.ToolCallId.make(`call-${request}`) },
          openedAt: epoch,
          channels: ["screen"],
          mayNotRespond: [],
          body: PlanBody.make({ plan: "the plan", editable: false })
        }
      }),
    Resolve: ({ request }) =>
      Requests.RequestResolved.make({ requestId: requestId(request), resolution: CompletedResolution.make({}) }),
    Withdraw: ({ request }) => Requests.RequestWithdrawn.make({ requestId: requestId(request), reason: "turn-ended" })
  })

export const eventsOf = (threadId: ThreadId.ThreadId, steps: ReadonlyArray<LogStep>): ReadonlyArray<ThreadEvent.ThreadEvent> =>
  Array.map(steps, (step, index) =>
    ThreadEvent.ThreadEvent.make({
      threadId,
      seq: Ids.Sequence.make(index + 1),
      at: epoch,
      device: null,
      initiator: SystemInitiator.make({}),
      commandId: null,
      body: bodyOf(step)
    }))
