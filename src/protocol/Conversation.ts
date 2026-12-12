import { Array, Option, Order, Record, Schema } from "effect"
import { dual } from "effect/Function"
import { Device, Initiator } from "./Actor.ts"
import { MessageId, Sequence } from "./Ids.ts"
import { Message } from "./Message.ts"

export const MessageSettled = Schema.TaggedStruct("MessageSettled", { message: Message })

export const MessagesRetracted = Schema.TaggedStruct("MessagesRetracted", {
  messageIds: Schema.NonEmptyArray(MessageId),
  reason: Schema.Literals(["superseded", "dropped"])
})

export const BranchSelected = Schema.TaggedStruct("BranchSelected", {
  leafId: MessageId,
  cause: Schema.Literals(["person", "turn"])
})

export const ConversationEvent = Schema.Union([MessageSettled, MessagesRetracted, BranchSelected]).pipe(
  Schema.toTaggedUnion("_tag")
)

export type ConversationEvent = typeof ConversationEvent.Type

export const MessageEntry = Schema.Struct({
  message: Message,
  device: Schema.NullOr(Device),
  initiator: Initiator,
  settledAt: Sequence
})

export type MessageEntry = typeof MessageEntry.Type

export const Tombstone = Schema.Struct({ parentId: Schema.NullOr(MessageId) })

export const ConversationState = Schema.Struct({
  messages: Schema.Record(MessageId, MessageEntry),
  retracted: Schema.Record(MessageId, Tombstone),
  activeLeaf: Schema.NullOr(MessageId)
})

export type ConversationState = typeof ConversationState.Type

export type Stamped = {
  readonly body: ConversationEvent
  readonly seq: Sequence
  readonly device: Device | null
  readonly initiator: Initiator
}

export const empty: ConversationState = { messages: {}, retracted: {}, activeLeaf: null }

export const knows: {
  (id: MessageId): (state: ConversationState) => boolean
  (state: ConversationState, id: MessageId): boolean
} = dual(
  2,
  (state: ConversationState, id: MessageId): boolean =>
    Record.has(state.messages, id) || Record.has(state.retracted, id)
)

const parentOf = (state: ConversationState, id: MessageId): Option.Option<MessageId | null> =>
  Option.orElse(
    Option.map(Record.get(state.messages, id), (entry) => entry.message.parentId),
    () => Option.map(Record.get(state.retracted, id), (tombstone) => tombstone.parentId)
  )

const chainFrom = (
  state: ConversationState,
  id: MessageId,
  stepsLeft: number
): Option.Option<ReadonlyArray<MessageId>> => {
  if (stepsLeft < 0) return Option.none()

  return Option.flatMap(Record.get(state.messages, id), ({ message }) =>
    message.parentId === null
      ? Option.some([id])
      : Option.map(chainFrom(state, message.parentId, stepsLeft - 1), Array.prepend(id))
  )
}

const settledChain = (state: ConversationState, id: MessageId) => chainFrom(state, id, Record.size(state.messages))

export const isVisible: {
  (id: MessageId): (state: ConversationState) => boolean
  (state: ConversationState, id: MessageId): boolean
} = dual(2, (state: ConversationState, id: MessageId): boolean => Option.isSome(settledChain(state, id)))

const nearestFrom = (state: ConversationState, id: MessageId, stepsLeft: number): MessageId | null => {
  if (isVisible(state, id)) return id
  if (stepsLeft < 0) return null

  return Option.match(parentOf(state, id), {
    onNone: () => null,
    onSome: (parentId) => (parentId === null ? null : nearestFrom(state, parentId, stepsLeft - 1))
  })
}

export const nearestVisible: {
  (id: MessageId): (state: ConversationState) => MessageId | null
  (state: ConversationState, id: MessageId): MessageId | null
} = dual(2, (state: ConversationState, id: MessageId): MessageId | null =>
  nearestFrom(state, id, Record.size(state.messages) + Record.size(state.retracted))
)

export const path = (state: ConversationState): ReadonlyArray<MessageEntry> =>
  state.activeLeaf === null
    ? []
    : Option.match(settledChain(state, state.activeLeaf), {
        onNone: () => [],
        onSome: (chain) => Array.getSomes(Array.reverse(chain).map((id) => Record.get(state.messages, id)))
      })

const siblingOrder = Order.combine(
  Order.mapInput(Order.Number, (entry: MessageEntry) => entry.message.createdAt.epochMilliseconds),
  Order.mapInput(Order.String, (entry: MessageEntry) => entry.message.id)
)

export const siblings: {
  (id: MessageId): (state: ConversationState) => ReadonlyArray<MessageEntry>
  (state: ConversationState, id: MessageId): ReadonlyArray<MessageEntry>
} = dual(2, (state: ConversationState, id: MessageId): ReadonlyArray<MessageEntry> =>
  Option.match(Record.get(state.messages, id), {
    onNone: () => [],
    onSome: ({ message }) =>
      Array.sort(
        Record.values(state.messages).filter(
          (entry) => entry.message.parentId === message.parentId && isVisible(state, entry.message.id)
        ),
        siblingOrder
      )
  })
)

const keepLeafVisible = (state: ConversationState): ConversationState => {
  if (state.activeLeaf === null) return state
  if (isVisible(state, state.activeLeaf)) return state

  return { ...state, activeLeaf: nearestVisible(state, state.activeLeaf) }
}

const settle = (state: ConversationState, event: Stamped, message: Message): ConversationState => {
  if (Record.has(state.retracted, message.id)) return state

  const entry: MessageEntry = {
    message,
    device: event.device,
    initiator: event.initiator,
    settledAt: event.seq
  }

  return {
    ...state,
    messages: Record.set(state.messages, message.id, entry),
    activeLeaf: message.parentId === state.activeLeaf ? message.id : state.activeLeaf
  }
}

const retractOne = (state: ConversationState, id: MessageId): ConversationState =>
  Option.match(Record.get(state.messages, id), {
    onNone: () => state,
    onSome: ({ message }) => ({
      ...state,
      messages: Record.remove(state.messages, id),
      retracted: Record.set(state.retracted, id, { parentId: message.parentId })
    })
  })

const retract = (state: ConversationState, ids: ReadonlyArray<MessageId>): ConversationState =>
  Array.reduce(ids, state, retractOne)

const select = (state: ConversationState, leafId: MessageId): ConversationState =>
  isVisible(state, leafId) ? { ...state, activeLeaf: leafId } : state

export const apply: {
  (event: Stamped): (state: ConversationState) => ConversationState
  (state: ConversationState, event: Stamped): ConversationState
} = dual(2, (state: ConversationState, event: Stamped): ConversationState =>
  keepLeafVisible(
    ConversationEvent.match(event.body, {
      MessageSettled: ({ message }) => settle(state, event, message),
      MessagesRetracted: ({ messageIds }) => retract(state, messageIds),
      BranchSelected: ({ leafId }) => select(state, leafId)
    })
  )
)
