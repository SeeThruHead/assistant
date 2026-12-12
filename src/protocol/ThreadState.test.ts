import { assert, describe, it } from "@effect/vitest"
import { Array, Option, Record, Schema } from "effect"
import * as Apps from "./Apps.ts"
import * as Conversation from "./Conversation.ts"
import * as Files from "./Files.ts"
import * as Requests from "./Requests.ts"
import * as Run from "./Run.ts"
import { type ThreadEvent, ThreadEventBody } from "./ThreadEvent.ts"
import * as ThreadMeta from "./ThreadMeta.ts"
import * as ThreadState from "./ThreadState.ts"
import * as EventLog from "./testing/EventLog.ts"
import * as LogRules from "./testing/LogRules.ts"

const Picks = Schema.Array(Schema.Int)

const withoutSeqs = (state: ThreadState.ThreadState) => ({
  ...state,
  cursor: null,
  conversation: {
    ...state.conversation,
    messages: Record.map(state.conversation.messages, ({ settledAt: _settledAt, ...entry }) => entry)
  }
})

const lastSeq = (log: ReadonlyArray<ThreadEvent>): number =>
  Option.match(Array.last(log), { onNone: () => 0, onSome: (event) => event.seq })

describe("ThreadState", () => {
  it.prop("every generated log keeps the server rules a log can show", [EventLog.arbitrary], ([log]) => {
    assert.deepStrictEqual(
      LogRules.check(log).map(({ rule, seq, detail }) => `${rule} at ${seq}: ${detail}`),
      []
    )
  })

  it.prop("F1: re-delivering events already applied changes nothing", [EventLog.arbitrary, Picks], ([log, picks]) => {
    assert.deepStrictEqual(EventLog.replayAll(EventLog.redelivered(log, picks)), EventLog.replayAll(log))
  })

  it.prop("F2: replaying in two batches equals replaying once", [EventLog.arbitrary, Schema.Int], ([log, cut]) => {
    const split = Math.abs(cut) % (log.length + 1)
    const once = EventLog.replayAll(log)
    const twice = ThreadState.replay(EventLog.replayAll(log.slice(0, split)), log.slice(split))

    assert.deepStrictEqual(twice, once)
  })

  it.prop(
    "F3: gaps in seq change nothing but the cursor and the seqs messages settled at",
    [EventLog.arbitrary, Picks],
    ([log, gaps]) => {
      const gapped = EventLog.renumbered(log, gaps)

      assert.deepStrictEqual(withoutSeqs(EventLog.replayAll(gapped)), withoutSeqs(EventLog.replayAll(log)))
      assert.strictEqual(EventLog.replayAll(gapped).cursor ?? 0, lastSeq(gapped))
    }
  )

  it.prop(
    "replay from any cursor equals full replay (resume after a reconnect)",
    [EventLog.arbitrary, Schema.Int],
    ([log, cut]) => {
      const cursor = Math.abs(cut) % (lastSeq(log) + 1)
      const resumed = ThreadState.replay(EventLog.replayAll(EventLog.prefix(log, cursor)), EventLog.after(log, cursor))

      assert.deepStrictEqual(resumed, EventLog.replayAll(log))
    }
  )

  it.prop(
    "F6: replaying the compacted log after any cursor equals replaying the full log",
    [EventLog.arbitrary, Schema.Int],
    ([log, cut]) => {
      const cursor = Math.abs(cut) % (lastSeq(log) + 1)
      const live = EventLog.replayAll(EventLog.prefix(log, cursor))

      assert.deepStrictEqual(
        ThreadState.replay(live, EventLog.after(EventLog.compact(log), cursor)),
        EventLog.replayAll(log)
      )
    }
  )

  it.prop(
    "F7: after a turn ends no preview of it remains and requests are untouched",
    [EventLog.arbitrary],
    ([log]) => {
      Array.scan(log, EventLog.initial, ThreadState.apply).forEach((state, index) => {
        const event = log[index]
        if (event === undefined) return
        const next = ThreadState.apply(state, event)
        if (!Run.RunEvent.guards.TurnEnded(event.body)) return
        const ended = event.body.turnId

        assert.isFalse(Record.values(next.run.previews).some((preview) => preview.turnId === ended))
        assert.deepStrictEqual(next.requests, state.requests)
      })
    }
  )

  it.prop(
    "F14: each family state is its own fold over its own events, apart from edges E1 to E3",
    [EventLog.arbitrary],
    ([log]) => {
      const state = EventLog.replayAll(log)
      const bodies = log.map((event) => event.body)

      assert.deepStrictEqual(
        state.requests,
        Array.reduce(bodies.filter(isRequestEvent), Requests.empty, Requests.apply)
      )
      assert.deepStrictEqual(state.meta, Array.reduce(bodies.filter(isMetaEvent), ThreadMeta.empty, ThreadMeta.apply))
      assert.deepStrictEqual(state.files, Array.reduce(bodies.filter(isFileEvent), Files.empty, Files.apply))
      assert.deepStrictEqual(state.apps, Array.reduce(bodies.filter(isAppEvent), Apps.empty, Apps.apply))
    }
  )

  it.prop("F17: pending steers never include a message the conversation knows", [EventLog.arbitrary], ([log]) => {
    const state = EventLog.replayAll(log)

    assert.isFalse(ThreadState.pendingSteers(state).some((id) => Conversation.knows(state.conversation, id)))
  })

  it.prop(
    "F12: run status reads only the open turn, its requests and the last outcome",
    [EventLog.arbitrary],
    ([log]) => {
      const state = EventLog.replayAll(log)
      const unrelated = { ...state, conversation: Conversation.empty, meta: ThreadMeta.empty, files: Files.empty }

      assert.deepStrictEqual(ThreadState.runStatus(unrelated), ThreadState.runStatus(state))
    }
  )
})

const isRequestEvent = ThreadEventBody.isAnyOf(Requests.RequestEvent.discriminants)
const isMetaEvent = ThreadEventBody.isAnyOf(ThreadMeta.ThreadMetaEvent.discriminants)
const isFileEvent = ThreadEventBody.isAnyOf(Files.FileEvent.discriminants)
const isAppEvent = ThreadEventBody.isAnyOf(Apps.AppEvent.discriminants)
