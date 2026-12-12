import { Array, Match, Option } from "effect"
import type { MessageId, QueueEdit, QueueItem } from "../protocol/ChatProtocol.ts"

export type EditedQueue = {
  readonly queue: ReadonlyArray<QueueItem>
  readonly sendNow: Option.Option<QueueItem>
}

const without = (queue: ReadonlyArray<QueueItem>, id: MessageId) => Array.filter(queue, (item) => item.id !== id)

const insertedAt = (queue: ReadonlyArray<QueueItem>, item: QueueItem, index: number) => [
  ...Array.take(queue, index),
  item,
  ...Array.drop(queue, index)
]

const edited = (queue: ReadonlyArray<QueueItem>, edit: QueueEdit, item: QueueItem): EditedQueue =>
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
  apply: (queue: ReadonlyArray<QueueItem>, edit: QueueEdit): Option.Option<EditedQueue> =>
    Option.map(Array.findFirst(queue, (item) => item.id === edit.id), (item) => edited(queue, edit, item))
}
