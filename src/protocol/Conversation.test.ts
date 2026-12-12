import { assert, describe, it } from "@effect/vitest"
import { Arbitrary, Array, Option, Record, Schema } from "effect"
import { flow } from "effect/Function"
import * as Conversation from "./Conversation.ts"
import { MessageId, Sequence, TurnId } from "./Ids.ts"
import { Author, Message } from "./Message.ts"
import * as Run from "./Run.ts"
import type { ThreadEvent } from "./ThreadEvent.ts"
import * as ThreadState from "./ThreadState.ts"
import * as EventLog from "./testing/EventLog.ts"
import * as Reference from "./testing/ReferenceThread.ts"

const statesOf = (log: ReadonlyArray<ThreadEvent>): ReadonlyArray<ThreadState.ThreadState> =>
  Array.scan(log, EventLog.initial, ThreadState.apply)

const agentDo = (state: ThreadState.ThreadState, decision: Reference.Decision): ThreadState.ThreadState =>
  Reference.decide(state, Reference.agentOrigin, decision).state

const id = (value: string) => MessageId.make(value)

const isConnected = (path: ReadonlyArray<Conversation.MessageEntry>): boolean =>
  path.every((entry, index) =>
    index === 0 ? entry.message.parentId === null : entry.message.parentId === path[index - 1]?.message.id
  )

const lastSettledParent = (log: ReadonlyArray<ThreadEvent>, messageId: MessageId): Option.Option<MessageId | null> =>
  Array.findLast(
    log.flatMap((event) =>
      Conversation.ConversationEvent.guards.MessageSettled(event.body) ? [event.body.message] : []
    ),
    (message) => message.id === messageId
  ).pipe(Option.map((message) => message.parentId))

const PreviewParts = Arbitrary.array(Arbitrary.schema(Run.PreviewPart), { maxLength: 6 })

describe("Conversation", () => {
  it.prop(
    "F4: whatever previews came first, the settled message wins and its preview is gone",
    [EventLog.arbitrary, PreviewParts, Arbitrary.schema(Message)],
    ([log, parts, generated]) => {
      const message = { ...generated, id: id("settled-after-previews") }
      const state = EventLog.replayAll(log)
      const turnId = TurnId.make("turn-of-previews")
      const settledState = agentDo(
        state,
        flow(
          Reference.push(
            Run.PreviewStarted.make({ messageId: message.id, turnId, parentId: null, author: message.author })
          ),
          (draft) =>
            Array.reduce(parts, draft, (current, part) =>
              Reference.push(Run.PreviewStreamed.make({ messageId: message.id, part }))(current)
            ),
          Reference.push(Conversation.MessageSettled.make({ message }))
        )
      )

      assert.deepStrictEqual(
        Option.map(Record.get(settledState.conversation.messages, message.id), (entry) => entry.message),
        Option.some(message)
      )
      assert.isFalse(Record.has(settledState.run.previews, message.id))
    }
  )

  it.prop(
    "F5: a retracted id never comes back and the active leaf is always visible",
    [EventLog.arbitrary],
    ([log]) => {
      statesOf(log).forEach((state, index, states) => {
        const later = states.slice(index)
        const leaf = state.conversation.activeLeaf

        assert.isTrue(leaf === null || Conversation.isVisible(state.conversation, leaf))
        Record.keys(state.conversation.retracted).forEach((retracted) =>
          later.forEach((next) => assert.isFalse(Record.has(next.conversation.messages, retracted)))
        )
      })
    }
  )

  it.prop(
    "F5: no surviving message's parent differs from the parent it last settled with",
    [EventLog.arbitrary],
    ([log]) => {
      const state = EventLog.replayAll(log)

      Record.values(state.conversation.messages).forEach(({ message }) =>
        assert.deepStrictEqual(lastSettledParent(log, message.id), Option.some(message.parentId))
      )
    }
  )

  it.prop("F9: the path runs from a root to the active leaf after every event", [EventLog.arbitrary], ([log]) => {
    statesOf(log).forEach((state) => {
      const path = Conversation.path(state.conversation)

      assert.isTrue(isConnected(path))
      assert.strictEqual(
        Option.getOrNull(Option.map(Array.last(path), (entry) => entry.message.id)),
        state.conversation.activeLeaf
      )
    })
  })

  it.prop(
    "F9: selecting a visible message makes the path end there",
    [EventLog.arbitrary, Schema.Int],
    ([log, pick]) => {
      const state = EventLog.replayAll(log)
      const visible = Record.keys(state.conversation.messages).filter((key) =>
        Conversation.isVisible(state.conversation, key)
      )
      if (visible.length === 0) return
      const leaf = visible[Math.abs(pick) % visible.length] ?? id("unreachable")
      const selected = agentDo(state, Reference.selectBranch(leaf))

      assert.strictEqual(
        Option.getOrNull(Option.map(Array.last(Conversation.path(selected.conversation)), (entry) => entry.message.id)),
        leaf
      )
    }
  )

  it.prop(
    "F19: a retraction naming only messages of earlier turns changes nothing but the cursor",
    [EventLog.arbitrary],
    ([log]) => {
      const state = EventLog.replayAll(log)
      const earlier = Record.values(state.conversation.messages)
        .filter((entry) => entry.message.turnId !== state.run.openTurn?.turnId)
        .map((entry) => entry.message.id)

      Array.match(earlier, {
        onEmpty: () => undefined,
        onNonEmpty: (messageIds) => {
          const after = agentDo(
            state,
            Reference.push(Conversation.MessagesRetracted.make({ messageIds, reason: "superseded" }))
          )

          assert.deepStrictEqual({ ...after, cursor: state.cursor }, state)
        }
      })
    }
  )

  it("F19: in a mixed retraction only the open turn's messages are removed", () => {
    const opened = EventLog.replayAll(
      EventLog.logFrom([
        EventLog.Step.cases.Send.make({ mode: "queue", text: "hi" }),
        EventLog.Step.cases.Finish.make({ outcome: "Completed" }),
        EventLog.Step.cases.Send.make({ mode: "queue", text: "more" }),
        EventLog.Step.cases.SettleReply.make({})
      ])
    )
    const ofOpenTurn = (entry: Conversation.MessageEntry) => entry.message.turnId === opened.run.openTurn?.turnId
    const entries = Record.values(opened.conversation.messages)
    const earlier = entries.filter((entry) => !ofOpenTurn(entry)).map((entry) => entry.message.id)
    const current = entries.filter(ofOpenTurn).map((entry) => entry.message.id)
    const retracted = agentDo(
      opened,
      Reference.push(
        Conversation.MessagesRetracted.make({
          messageIds: [id("never-seen"), ...earlier, ...current],
          reason: "superseded"
        })
      )
    )

    assert.strictEqual(earlier.length, 2)
    assert.strictEqual(current.length, 2)
    assert.deepStrictEqual(Record.keys(retracted.conversation.retracted).toSorted(), [...current].toSorted())
    earlier.forEach((earlierId) => assert.isTrue(Record.has(retracted.conversation.messages, earlierId)))
  })

  it("follows parents through retracted messages to the nearest visible one, and stops on a cycle", () => {
    const at = Reference.instantAt(1)
    const message = (value: string, parent: string | null) => ({
      message: {
        id: id(value),
        parentId: parent === null ? null : id(parent),
        turnId: null,
        author: Author.cases.System.make({}),
        parts: [],
        createdAt: at,
        aborted: false
      },
      device: null,
      initiator: Reference.agentOrigin.initiator,
      settledAt: Sequence.make(1)
    })
    const state: Conversation.ConversationState = {
      messages: {
        [id("root")]: message("root", null),
        [id("a")]: message("a", "b"),
        [id("b")]: message("b", "a")
      },
      retracted: { [id("gone")]: { parentId: id("root") }, [id("orphan")]: { parentId: id("missing") } },
      activeLeaf: id("root")
    }

    assert.strictEqual(Conversation.nearestVisible(state, id("gone")), id("root"))
    assert.strictEqual(Conversation.nearestVisible(state, id("orphan")), null)
    assert.strictEqual(Conversation.nearestVisible(state, id("a")), null)
    assert.isFalse(Conversation.isVisible(state, id("a")))
    assert.deepStrictEqual(Conversation.siblings(state, id("a")), [])
    assert.deepStrictEqual(Conversation.siblings(state, id("unknown")), [])
    assert.deepStrictEqual(
      Conversation.siblings(state, id("root")).map((entry) => entry.message.id),
      [id("root")]
    )
    assert.deepStrictEqual(Conversation.path({ ...state, activeLeaf: id("a") }), [])
  })
})
