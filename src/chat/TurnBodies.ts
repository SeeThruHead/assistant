import { Array, type DateTime, Match, Option, Schema } from "effect"
import {
  AgentId,
  Author,
  ClientMessageId,
  Initiator,
  MessageId,
  MessageSettled,
  type QueueItem,
  RequestStatus,
  type RequestId,
  type ThreadEventBody,
  type ThreadState,
  type TurnId,
  type UserPart,
  type RequestOrigin
} from "../protocol/ChatProtocol.ts"
import { Conversation } from "../protocol/ThreadFold.ts"
import type { SteerDraft } from "./TurnTranslator.ts"
import { TurnTranslator } from "./TurnTranslator.ts"

export type Caller = { readonly device: QueueItem["device"]; readonly initiator: Initiator }

export type Answer = {
  readonly id: ClientMessageId
  readonly parts: Array.NonEmptyReadonlyArray<UserPart>
  readonly caller: Caller
}

export type CallerSteer = SteerDraft & { readonly caller: Caller }

const [PersonAuthor] = Author.members

const [, AgentInitiator, , , , , SystemInitiator] = Initiator.members

const [OpenStatus] = RequestStatus.members

const assistantCaller: Caller = { device: null, initiator: AgentInitiator.make({ agentId: AgentId.make("assistant") }) }

const serverCaller: Caller = { device: null, initiator: SystemInitiator.make({}) }

const isPersonAuthor =Schema.is(PersonAuthor)

const isOpen = Schema.is(OpenStatus)

const decodeClientMessageId = Schema.decodeUnknownOption(ClientMessageId)

const turnOfOrigin = (origin: RequestOrigin): TurnId | null =>
  Match.valueTags(origin, {
    Turn: ({ turnId }) => turnId,
    App: () => null,
    Child: ({ turnId }) => turnId
  })

const settledAnswer = (answer: Answer, chain: { readonly parentId: MessageId | null; readonly turnId: TurnId; readonly at: DateTime.Utc }) =>
  MessageSettled.make({
    message: {
      id: answer.id,
      parentId: chain.parentId,
      turnId: chain.turnId,
      author: TurnTranslator.authorOf(answer.caller.initiator),
      parts: answer.parts,
      createdAt: chain.at,
      aborted: false
    }
  })

const personMessagesAfter = (state: ThreadState, parentId: MessageId) =>
  Array.filter(
    Array.drop(Array.dropWhile(Conversation.path(state.conversation), (entry) => entry.message.id !== parentId), 1),
    (entry) => isPersonAuthor(entry.message.author)
  )

export const TurnBodies = {
  assistant: assistantCaller,

  server: serverCaller,

  answersChained: (answers: ReadonlyArray<Answer>, chain: { readonly parentId: MessageId | null; readonly turnId: TurnId; readonly at: DateTime.Utc }): ReadonlyArray<ThreadEventBody> =>
    Array.zipWith(answers, [chain.parentId, ...Array.map(answers, (answer) => answer.id)], (answer, parentId) =>
      settledAnswer(answer, { ...chain, parentId })),

  openRequestsOf: (state: ThreadState, turnId: TurnId): ReadonlyArray<RequestId> =>
    Array.map(
      Array.filter(Object.values(state.requests.entries), ({ request, status }) =>
        isOpen(status) && turnOfOrigin(request.origin) === turnId),
      ({ request }) => request.id
    ),

  isOpenRequest: (state: ThreadState, requestId: RequestId) =>
    Option.match(Option.fromNullishOr(state.requests.entries[requestId]), {
      onNone: () => false,
      onSome: ({ status }) => isOpen(status)
    }),

  droppedTurn: (state: ThreadState, parentId: MessageId): Option.Option<ClientMessageId> => {
    const following = personMessagesAfter(state, parentId)

    return following.length === 1 ? Option.flatMap(Array.head(following), (entry) => decodeClientMessageId(entry.message.id)) : Option.none()
  },

  answerOfQueueItem: (item: QueueItem): Answer => ({
    id: item.id,
    parts: item.parts,
    caller: { device: item.device, initiator: item.initiator }
  })
}
