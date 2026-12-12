import { Actor, Ids, MessagePart, Rpcs, Run } from "@chat-primitives/core/protocol"
import { assert, describe, it } from "@effect/vitest"
import { Array, DateTime, Option } from "effect"
import { QueueEdits } from "./QueueEdits.ts"

const [TextPart] = MessagePart.UserPart.members

const [, , , , , , SystemInitiator] = Actor.Initiator.members

const [, , Move, SendNow] = Rpcs.QueueEdit.members

const item = (n: number): Run.QueueItem => ({
  id: Ids.ClientMessageId.make(`6f1f3c52-55b8-4d3c-9d0a-${n.toString().padStart(12, "0")}`),
  parts: [TextPart.make({ type: "text", text: `item ${n}` })],
  settings: {},
  enqueuedAt: DateTime.makeUnsafe(0),
  device: null,
  initiator: SystemInitiator.make({})
})

const queue = [item(1), item(2), item(3)]

const ids = (items: ReadonlyArray<Run.QueueItem>) => Array.map(items, (queued) => queued.id)

describe("QueueEdits", () => {
  it("moves an item to a new position and keeps the rest in order", () => {
    const edited = QueueEdits.apply(queue, Move.make({ id: item(3).id, toIndex: 0 }))

    assert.deepStrictEqual(Option.map(edited, (result) => ids(result.queue)), Option.some(ids([item(3), item(1), item(2)])))
  })

  it("takes a send-now item out of the queue and hands it back to steer", () => {
    const edited = QueueEdits.apply(queue, SendNow.make({ id: item(2).id }))

    assert.deepStrictEqual(Option.map(edited, (result) => ids(result.queue)), Option.some(ids([item(1), item(3)])))
    assert.deepStrictEqual(Option.flatMap(edited, (result) => Option.map(result.sendNow, (sent) => sent.id)), Option.some(item(2).id))
  })

  it("finds nothing to edit for an id that is not queued", () => {
    assert.isTrue(Option.isNone(QueueEdits.apply(queue, Move.make({ id: Ids.MessageId.make("elsewhere"), toIndex: 0 }))))
  })
})
