import { Actor, Conversation, Ids, Message, MessagePart, Requests, Run, ThreadEvent, ThreadState } from "@chat-primitives/core/protocol"
import { Array, type DateTime, Match, Option, Record, Schema } from "effect"
import type { SteerDraft } from "./TurnTranslator.ts"
import { TurnTranslator } from "./TurnTranslator.ts"

export type Caller = { readonly device: Run.QueueItem["device"]; readonly initiator: Actor.Initiator }

export type Answer = {
  readonly id: typeof Ids.ClientMessageId.Type
  readonly parts: Array.NonEmptyReadonlyArray<MessagePart.UserPart>
  readonly caller: Caller
}

export type CallerSteer = SteerDraft & { readonly caller: Caller }

const [PersonAuthor, AgentAuthor] = Message.Author.members

const isAgentAuthor = Schema.is(AgentAuthor)

const isUserPart = Schema.is(MessagePart.UserPart)

const [, AgentInitiator, , , , , SystemInitiator] = Actor.Initiator.members

const [OpenStatus] = Requests.RequestStatus.members

const assistantCaller: Caller = { device: null, initiator: AgentInitiator.make({ agentId: Ids.AgentId.make("assistant") }) }

const serverCaller: Caller = { device: null, initiator: SystemInitiator.make({}) }

const isPersonAuthor = Schema.is(PersonAuthor)

const isOpen = Schema.is(OpenStatus)

const decodeClientMessageId = Schema.decodeUnknownOption(Ids.ClientMessageId)

const turnOfOrigin = (origin: Requests.RequestOrigin): Ids.TurnId | null =>
  Match.valueTags(origin, {
    Turn: ({ turnId }) => turnId,
    App: () => null,
    Child: ({ turnId }) => turnId
  })

const settledAnswer = (answer: Answer, chain: { readonly parentId: Ids.MessageId | null; readonly turnId: Ids.TurnId; readonly at: DateTime.Utc }) =>
  Conversation.MessageSettled.make({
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

const personMessagesAfter = (state: ThreadState.ThreadState, parentId: Ids.MessageId) =>
  Array.filter(
    Array.drop(Array.dropWhile(Conversation.path(state.conversation), (entry) => entry.message.id !== parentId), 1),
    (entry) => isPersonAuthor(entry.message.author)
  )

const promptAt = (conversation: Conversation.ConversationState, id: Ids.MessageId | null, stepsLeft: number): Option.Option<Conversation.MessageEntry> => {
  if (id === null || stepsLeft < 0) return Option.none()

  return Option.flatMap(Record.get(conversation.messages, id), (entry) =>
    isAgentAuthor(entry.message.author) ? promptAt(conversation, entry.message.parentId, stepsLeft - 1) : Option.some(entry))
}

const userPartsOf = (message: Message.Message): Option.Option<Array.NonEmptyReadonlyArray<MessagePart.UserPart>> => {
  const parts = Array.filter(message.parts, isUserPart)

  return Array.isReadonlyArrayNonEmpty(parts) ? Option.some(parts) : Option.none()
}

export const TurnBodies = {
  assistant: assistantCaller,

  server: serverCaller,

  answersChained: (answers: ReadonlyArray<Answer>, chain: { readonly parentId: Ids.MessageId | null; readonly turnId: Ids.TurnId; readonly at: DateTime.Utc }): ReadonlyArray<ThreadEvent.ThreadEventBody> =>
    Array.zipWith(answers, [chain.parentId, ...Array.map(answers, (answer) => answer.id)], (answer, parentId) =>
      settledAnswer(answer, { ...chain, parentId })),

  openRequestsOf: (state: ThreadState.ThreadState, turnId: Ids.TurnId): ReadonlyArray<Ids.RequestId> =>
    Array.map(
      Array.filter(Object.values(state.requests.entries), ({ request, status }) =>
        isOpen(status) && turnOfOrigin(request.origin) === turnId),
      ({ request }) => request.id
    ),

  isOpenRequest: (state: ThreadState.ThreadState, requestId: Ids.RequestId) =>
    Option.match(Option.fromNullishOr(state.requests.entries[requestId]), {
      onNone: () => false,
      onSome: ({ status }) => isOpen(status)
    }),

  droppedTurn: (state: ThreadState.ThreadState, resuming: { readonly parentId: Ids.MessageId; readonly leaf: Ids.MessageId | null }): Option.Option<typeof Ids.ClientMessageId.Type> => {
    const following = personMessagesAfter({ ...state, conversation: { ...state.conversation, activeLeaf: resuming.leaf } }, resuming.parentId)

    return following.length === 1 ? Option.flatMap(Array.head(following), (entry) => decodeClientMessageId(entry.message.id)) : Option.none()
  },

  regeneration: (state: ThreadState.ThreadState, messageId: Ids.MessageId, caller: Caller): Option.Option<{ readonly answer: Answer; readonly parentId: Ids.MessageId | null }> => {
    if (!Conversation.isVisible(state.conversation, messageId)) return Option.none()

    return Option.flatMap(promptAt(state.conversation, messageId, Record.size(state.conversation.messages)), (entry) =>
      Option.map(userPartsOf(entry.message), (parts) => ({ answer: { id: entry.message.id, parts, caller }, parentId: entry.message.parentId })))
  },

  promptOf: (answers: Array.NonEmptyReadonlyArray<Answer>) => ({
    message: Array.headNonEmpty(answers).id,
    parts: Array.flatMap(answers, (answer) => answer.parts)
  }),

  answerOfQueueItem: (item: Run.QueueItem): Answer => ({
    id: item.id,
    parts: item.parts,
    caller: { device: item.device, initiator: item.initiator }
  })
}
