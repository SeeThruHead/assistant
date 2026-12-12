import { Array, DateTime, Match, Schema } from "effect"
import { Response } from "effect/ai"
import {
  AgentId,
  Author,
  BranchSelected,
  Initiator,
  RequestBody,
  RequestOrigin,
  Resolution,
  ThreadEvent,
  TurnOutcome,
  ClientMessageId,
  MessageId,
  MessageSettled,
  MessagesRetracted,
  PreviewDropped,
  PreviewStarted,
  PreviewStreamed,
  QueueChanged,
  RequestId,
  RequestOpened,
  RequestResolved,
  RequestWithdrawn,
  Sequence,
  type ThreadEventBody,
  type ThreadId,
  ToolCallId,
  TurnEnded,
  TurnId,
  TurnStarted,
  TurnSteered
} from "./ChatProtocol.ts"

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

const messageId = (slot: number) => MessageId.make(`message-${slot}`)

const steerId = (slot: number) => ClientMessageId.make(`00000000-0000-4000-8000-00000000000${slot}`)

const turnId = (slot: number) => TurnId.make(`turn-${slot}`)

const requestId = (slot: number) => RequestId.make(`request-${slot}`)

const [, AgentAuthor] = Author.members

const [, , , , , , SystemInitiator] = Initiator.members

const [Completed] = TurnOutcome.members

const [TurnOrigin] = RequestOrigin.members

const [, , PlanBody] = RequestBody.members

const [, , CompletedResolution] = Resolution.members

const agent = AgentAuthor.make({ agentId: AgentId.make("assistant") })

export const bodyOf = (step: LogStep): ThreadEventBody =>
  Match.valueTags(step, {
    Settle: ({ slot, parent, turn, text }) =>
      MessageSettled.make({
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
    Retract: ({ slot }) => MessagesRetracted.make({ messageIds: [messageId(slot)], reason: "superseded" }),
    Select: ({ slot }) => BranchSelected.make({ leafId: messageId(slot), cause: "person" }),
    Preview: ({ slot, turn }) =>
      PreviewStarted.make({ messageId: messageId(slot), turnId: turnId(turn), parentId: null, author: agent }),
    Stream: ({ slot, text }) =>
      PreviewStreamed.make({ messageId: messageId(slot), part: Response.makePart("text-delta", { id: "text", delta: text }) }),
    Drop: ({ slot }) => PreviewDropped.make({ messageIds: [messageId(slot)], reason: "discarded" }),
    Start: ({ turn, answers }) => TurnStarted.make({ turnId: turnId(turn), answers: [messageId(answers)] }),
    End: ({ turn, tokens }) =>
      TurnEnded.make({
        turnId: turnId(turn),
        outcome: Completed.make({}),
        usage: { inputTokens: tokens, outputTokens: tokens, cacheReadTokens: 0, cacheWriteTokens: 0 }
      }),
    Steer: ({ turn, slot }) => TurnSteered.make({ turnId: turnId(turn), messageId: steerId(slot) }),
    Queue: ({ held }) => QueueChanged.make({ items: [], held }),
    Open: ({ request, turn }) =>
      RequestOpened.make({
        request: {
          id: requestId(request),
          origin: TurnOrigin.make({ turnId: turnId(turn) }),
          anchor: { messageId: null, toolCallId: ToolCallId.make(`call-${request}`) },
          openedAt: epoch,
          channels: ["screen"],
          mayNotRespond: [],
          body: PlanBody.make({ plan: "the plan", editable: false })
        }
      }),
    Resolve: ({ request }) =>
      RequestResolved.make({ requestId: requestId(request), resolution: CompletedResolution.make({}) }),
    Withdraw: ({ request }) => RequestWithdrawn.make({ requestId: requestId(request), reason: "turn-ended" })
  })

export const eventsOf = (threadId: ThreadId, steps: ReadonlyArray<LogStep>): ReadonlyArray<ThreadEvent> =>
  Array.map(steps, (step, index) =>
    ThreadEvent.make({
      threadId,
      seq: Sequence.make(index + 1),
      at: epoch,
      device: null,
      initiator: SystemInitiator.make({}),
      commandId: null,
      body: bodyOf(step)
    }))
