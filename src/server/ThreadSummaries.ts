import { Conversation, Ids, Message, MessagePart, Requests, ThreadList, type ThreadId, ThreadState } from "@chat-primitives/core/protocol"
import { Array, DateTime, Option, Order, Record, Schema } from "effect"

export const ListState = Schema.Struct({
  pinned: Schema.Boolean,
  archived: ThreadList.ArchiveState,
  tags: Schema.Array(Schema.String),
  group: Schema.Array(Schema.String),
  readThrough: Schema.NullOr(Ids.Sequence)
})

export type ListState = typeof ListState.Type

export const emptyListState: ListState = { pinned: false, archived: ThreadList.ArchiveState.cases.Active.make({}), tags: [], group: [], readThrough: null }

const isText = Schema.is(MessagePart.TextPart)

const isAgent = Schema.is(Message.Author.cases.Agent)

const titleLength = 60

const textOf = (entry: Conversation.MessageEntry) => Array.join(Array.map(Array.filter(entry.message.parts, isText), (part) => part.text), " ")

const byCreation = Order.mapInput(DateTime.Order, (entry: Conversation.MessageEntry) => entry.message.createdAt)

const messagesByCreation = (state: ThreadState.ThreadState) => Array.sort(Record.values(state.conversation.messages), byCreation)

const fallbackTitle = (state: ThreadState.ThreadState) =>
  Option.getOrElse(
    Option.map(Array.findFirst(messagesByCreation(state), (entry) => !isAgent(entry.message.author)), (entry) => textOf(entry).slice(0, titleLength)),
    () => "New chat"
  )

const lastReplyOf = (state: ThreadState.ThreadState) =>
  Option.map(Array.findLast(Conversation.path(state.conversation), (entry) => isAgent(entry.message.author)), textOf)

const openRequestCount = (state: ThreadState.ThreadState) => Array.filter(Record.values(state.requests.entries), Requests.isOpen).length

const epoch = DateTime.makeUnsafe(0)

export const ThreadSummaries = {
  isListed: (state: ThreadState.ThreadState) => state.meta.created && !state.meta.deleted,

  summaryOf: (threadId: ThreadId.PersistentThreadId, state: ThreadState.ThreadState, list: ListState): typeof ThreadList.ThreadSummary.Type => {
    const messages = messagesByCreation(state)
    const lastReply = lastReplyOf(state)

    return {
      id: threadId,
      title: state.meta.title ?? fallbackTitle(state),
      group: list.group,
      tags: list.tags,
      pinned: list.pinned,
      archived: list.archived,
      createdAt: Option.getOrElse(Option.map(Array.head(messages), (entry) => entry.message.createdAt), () => epoch),
      lastActivityAt: Option.getOrElse(Option.map(Array.last(messages), (entry) => entry.message.createdAt), () => epoch),
      head: state.cursor,
      readThrough: list.readThrough,
      runStatus: ThreadState.runStatus(state)._tag,
      needsYou: openRequestCount(state),
      ...Option.match(lastReply, { onNone: () => ({}), onSome: (text) => ({ lastReply: text }) }),
      forkedFrom: state.meta.forkedFrom,
      compareGroup: state.meta.compareGroup,
      processing: state.meta.processing,
      retention: state.meta.retention,
      shares: state.meta.shares,
      usage: state.run.usage,
      cost: state.run.cost,
      responsible: null
    }
  },

  matches: (filter: typeof ThreadList.ListFilter.Type, summary: typeof ThreadList.ThreadSummary.Type) => {
    if (filter.archived !== undefined && filter.archived !== !ThreadList.ArchiveState.guards.Active(summary.archived)) return false
    if (filter.needsYou === true && summary.needsYou === 0) return false
    if (filter.tags !== undefined && !Array.every(filter.tags, (tag) => Array.contains(summary.tags, tag))) return false

    return filter.group === undefined || Array.join(filter.group, "/") === Array.join(summary.group, "/")
  },

  withAction: (list: ListState, action: typeof ThreadList.ListAction.Type): ListState =>
    ThreadList.ListAction.match(action, {
      Pin: ({ pinned }) => ({ ...list, pinned }),
      Archive: ({ until }) => ({
        ...list,
        archived: until === null ? ThreadList.ArchiveState.cases.Archived.make({}) : ThreadList.ArchiveState.cases.Snoozed.make({ until })
      }),
      Unarchive: () => ({ ...list, archived: ThreadList.ArchiveState.cases.Active.make({}) }),
      SetTags: ({ tags }) => ({ ...list, tags }),
      Move: ({ group }) => ({ ...list, group })
    })
}
