import { Ids, Rpcs, Run } from "@chat-primitives/core/protocol"
import { Array, Match, Option } from "effect"

export type EditedQueue = {
  readonly queue: ReadonlyArray<Run.QueueItem>
  readonly sendNow: Option.Option<Run.QueueItem>
}

const without = (queue: ReadonlyArray<Run.QueueItem>, id: Ids.MessageId) => Array.filter(queue, (item) => item.id !== id)

const insertedAt = (queue: ReadonlyArray<Run.QueueItem>, item: Run.QueueItem, index: number) => [
  ...Array.take(queue, index),
  item,
  ...Array.drop(queue, index)
]

const edited = (queue: ReadonlyArray<Run.QueueItem>, edit: Rpcs.QueueEdit, item: Run.QueueItem): EditedQueue =>
  Match.valueTags(edit, {
    Remove: ({ id }) => ({ queue: without(queue, id), sendNow: Option.none() }),
    Replace: ({ id, parts }) => ({
      queue: Array.map(queue, (queued) => (queued.id === id ? { ...queued, parts } : queued)),
      sendNow: Option.none()
    }),
    Move: ({ id, toIndex }) => ({ queue: insertedAt(without(queue, id), item, toIndex), sendNow: Option.none() }),
    SendNow: ({ id }) => ({ queue: without(queue, id), sendNow: Option.some(item) })
  })

export const QueueEdits = {
  apply: (queue: ReadonlyArray<Run.QueueItem>, edit: Rpcs.QueueEdit): Option.Option<EditedQueue> =>
    Option.map(Array.findFirst(queue, (item) => item.id === edit.id), (item) => edited(queue, edit, item))
}
