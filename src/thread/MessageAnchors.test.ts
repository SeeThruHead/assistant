import { assert, describe, it } from "@effect/vitest"
import { Effect, Layer, Option } from "effect"
import { databaseLayer } from "../AssistantLive.ts"
import { SessionId } from "../conversation/Conversation.ts"
import { MessageAnchors } from "./MessageAnchors.ts"
import { MessageId, ThreadId, TranscriptUuid } from "./Thread.ts"

const anchors = MessageAnchors.layer.pipe(Layer.provide(databaseLayer(":memory:")))

const message = MessageId.make("2b0f9a8e-3c41-4f7a-9d55-7e1c6a0b9f10")

const thread = ThreadId.make("thread-a")

const anchorAt = (entry: string) => ({ session: SessionId.make("session-1"), entry: TranscriptUuid.make(entry) })

describe("MessageAnchors", () => {
  it.effect("moves a message's anchor to the latest transcript entry recorded for it", () =>
    Effect.gen(function*() {
      const store = yield* MessageAnchors

      const before = yield* store.anchorOf(message)

      yield* store.record({ message, thread, anchor: anchorAt("entry-1") })
      yield* store.record({ message, thread, anchor: anchorAt("entry-2") })

      const after = yield* store.anchorOf(message)

      assert.isTrue(Option.isNone(before))
      assert.deepStrictEqual(after, Option.some(anchorAt("entry-2")))
    }).pipe(Effect.provide(anchors)))
})
