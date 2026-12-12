import { assert, describe, it } from "@effect/vitest"
import { Effect, Layer, Option } from "effect"
import { databaseLayer } from "../AssistantLive.ts"
import { SessionId } from "../conversation/Conversation.ts"
import { GhostThreadId, MessageId, PersistentThreadId } from "../protocol/ChatProtocol.ts"
import { MessageAnchors } from "./MessageAnchors.ts"
import { TranscriptUuid } from "./Thread.ts"
import { ThreadStorage } from "./ThreadStorage.ts"

const anchors = MessageAnchors.layer.pipe(
  Layer.provide(ThreadStorage.layer),
  Layer.provide(databaseLayer(":memory:"))
)

const prompt = MessageId.make("2b0f9a8e-3c41-4f7a-9d55-7e1c6a0b9f10")

const reply = MessageId.make("entry-2")

const threadId = PersistentThreadId.make("thread-a")

const ghost = GhostThreadId.make("ghost_6f1f3c52-55b8-4d3c-9d0a-0b8f3f6f8c01")

const anchorAt = (entry: string) => ({ session: SessionId.make("session-1"), entry: TranscriptUuid.make(entry) })

describe("MessageAnchors", () => {
  it.effect("anchors every message of a turn at the latest transcript entry recorded for them", () =>
    Effect.gen(function*() {
      const store = yield* MessageAnchors

      const before = yield* store.anchorOf({ threadId, messageId: prompt })

      yield* store.record({ threadId, messageIds: [prompt], anchor: anchorAt("entry-1") })
      yield* store.record({ threadId, messageIds: [prompt, reply], anchor: anchorAt("entry-3") })

      const promptAnchor = yield* store.anchorOf({ threadId, messageId: prompt })
      const replyAnchor = yield* store.anchorOf({ threadId, messageId: reply })

      assert.isTrue(Option.isNone(before))
      assert.deepStrictEqual(promptAnchor, Option.some(anchorAt("entry-3")))
      assert.deepStrictEqual(replyAnchor, Option.some(anchorAt("entry-3")))
    }).pipe(Effect.provide(anchors)))

  it.effect("forgets a ghost thread's anchors when it closes", () =>
    Effect.gen(function*() {
      const store = yield* MessageAnchors

      yield* store.record({ threadId: ghost, messageIds: [prompt], anchor: anchorAt("entry-1") })

      const held = yield* store.anchorOf({ threadId: ghost, messageId: prompt })

      yield* store.forget(ghost)

      const forgotten = yield* store.anchorOf({ threadId: ghost, messageId: prompt })

      assert.isTrue(Option.isSome(held))
      assert.isTrue(Option.isNone(forgotten))
    }).pipe(Effect.provide(anchors)))
})
