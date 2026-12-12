import { assert, describe, it } from "@effect/vitest"
import { Array, DateTime, Option, pipe, Record } from "effect"
import * as Conversation from "./Conversation.ts"
import * as Cost from "./Cost.ts"
import { ClientMessageId, MessageId, ShareId } from "./Ids.ts"
import { Author } from "./Message.ts"
import { Processing } from "./Processing.ts"
import * as Run from "./Run.ts"
import { PersistentThreadId } from "./ThreadId.ts"
import * as ThreadMeta from "./ThreadMeta.ts"
import * as ThreadState from "./ThreadState.ts"
import * as ReferenceThread from "./testing/ReferenceThread.ts"

const thread = PersistentThreadId.make("views")

const prompt = MessageId.make("prompt")

const running = pipe(
  ReferenceThread.newThread(thread),
  ReferenceThread.send({
    id: prompt,
    parts: [{ type: "text", text: "hello" }],
    parentId: Option.none(),
    mode: "queue",
    settings: {}
  })
)

const finished = (outcome: Run.TurnOutcome) => ReferenceThread.finishTurn(outcome)(running).state

const statusOf = (draft: ReferenceThread.Draft) => ThreadState.runStatus(draft.state)

const { $is } = ThreadState.RunStatus

describe("run status", () => {
  it("is idle before any turn and running while a turn is open", () => {
    assert.isTrue($is("Idle")(statusOf(ReferenceThread.newThread(thread))))
    assert.isTrue($is("Running")(statusOf(running)))
  })

  it("awaits input while the turn has an open request", () => {
    const status = statusOf(ReferenceThread.openRequestOfKind("Question")(running))

    assert.isTrue($is("AwaitingInput")(status))
  })

  it("reads the last outcome once the turn ended", () => {
    const needed = Processing.cases.Device.make({})

    assert.isTrue($is("Idle")(ThreadState.runStatus(finished(Run.TurnOutcome.cases.Completed.make({})))))
    assert.isTrue(
      $is("Failed")(
        ThreadState.runStatus(finished(Run.TurnOutcome.cases.Failed.make({ message: "boom", retryable: true })))
      )
    )
    assert.isTrue(
      $is("LimitReached")(ThreadState.runStatus(finished(Run.TurnOutcome.cases.LimitReached.make({ limit: "rate" }))))
    )
    assert.isTrue(
      $is("LimitReached")(
        ThreadState.runStatus(
          finished(Run.TurnOutcome.cases.LimitReached.make({ limit: "budget", resetsAt: DateTime.makeUnsafe(0) }))
        )
      )
    )
    assert.isTrue(
      $is("RouteRefused")(
        ThreadState.runStatus(finished(Run.TurnOutcome.cases.RouteRefused.make({ floor: "device", needed })))
      )
    )
  })

  it("is interrupted with the queue held after a stop that holds", () => {
    const status = statusOf(ReferenceThread.stop("hold")(running))

    assert.isTrue($is("Interrupted")(status))
    assert.deepStrictEqual(status, ThreadState.RunStatus.Interrupted({ queueHeld: true }))
  })
})

describe("visible messages and steers", () => {
  it("shows settled messages on the path, then the open turn's previews", () => {
    const streaming = ReferenceThread.streamPreview("partial")(running)
    const visible = ThreadState.visibleMessages(streaming.state)

    assert.deepStrictEqual(
      visible.map((message) =>
        ThreadState.VisibleMessage.$match(message, { Settled: () => "settled", Previewing: () => "previewing" })
      ),
      ["settled", "previewing"]
    )
  })

  it("lists a steer as pending until its message settles", () => {
    const steer = ClientMessageId.make(ReferenceThread.uuidAt(7))
    const turnId = Option.getOrThrow(ReferenceThread.openTurn(running.state)).turnId
    const steered = ReferenceThread.push(Run.TurnSteered.make({ turnId, messageId: steer }))(running)

    assert.deepStrictEqual(ThreadState.pendingSteers(steered.state), [steer])
  })

  it("has an empty path when the active leaf is not a known message", () => {
    assert.deepStrictEqual(Conversation.path({ ...Conversation.empty, activeLeaf: MessageId.make("missing") }), [])
  })
})

describe("thread meta", () => {
  it("folds each meta event into its own field", () => {
    const share = { shareId: ShareId.make("share"), createdAt: DateTime.makeUnsafe(0), expiresAt: null }
    const settings = { ...ReferenceThread.defaultSettings, privacyFloor: "device" as const }
    const processing = Processing.cases.SelfHosted.make({ host: "sthdev" })
    const retention = ThreadMeta.Retention.cases.Days.make({ days: 30 })
    const folded = Array.reduce(
      [
        ThreadMeta.ThreadSettingsChanged.make({ settings }),
        ThreadMeta.RetentionChanged.make({ retention }),
        ThreadMeta.SharesChanged.make({ shares: [share] }),
        ThreadMeta.RouteChanged.make({ processing }),
        ThreadMeta.ThreadDeleted.make({})
      ],
      ThreadMeta.empty,
      ThreadMeta.apply
    )

    assert.deepStrictEqual(folded, {
      ...ThreadMeta.empty,
      settings,
      retention,
      shares: [share],
      processing,
      deleted: true
    })
  })
})

describe("Cost", () => {
  it("sums costs of one currency into one entry, estimated if any part was", () => {
    const totals = Array.reduce(
      [
        { amount: 3, currency: "USD", estimated: false },
        { amount: 1, currency: "CAD", estimated: false },
        { amount: 2, currency: "CAD", estimated: true }
      ],
      Array.empty<Cost.Cost>(),
      Cost.add
    )

    assert.deepStrictEqual(totals, [
      { amount: 3, currency: "USD", estimated: false },
      { amount: 3, currency: "CAD", estimated: true }
    ])
  })
})

const sibling = (id: string) =>
  Conversation.MessageSettled.make({
    message: {
      id: MessageId.make(id),
      parentId: null,
      turnId: null,
      author: Author.cases.System.make({}),
      parts: [{ type: "text", text: id }],
      createdAt: DateTime.makeUnsafe(0),
      aborted: false
    }
  })

describe("fold edges", () => {
  it("records where a forked thread came from", () => {
    const forkedFrom = { threadId: PersistentThreadId.make("source"), atMessageId: prompt }
    const folded = ThreadMeta.apply(
      ThreadMeta.empty,
      ThreadMeta.ThreadCreated.make({ forkedFrom, compareGroup: null, settings: ReferenceThread.defaultSettings })
    )

    assert.deepStrictEqual(folded.forkedFrom, forkedFrom)
  })

  it("ignores a preview start for a message that already settled", () => {
    const turnId = Option.getOrThrow(ReferenceThread.openTurn(running.state)).turnId
    const restarted = ReferenceThread.push(
      Run.PreviewStarted.make({ messageId: prompt, turnId, parentId: null, author: Author.cases.System.make({}) })
    )(running)

    assert.deepStrictEqual(restarted.state.run, running.state.run)
  })

  it("finds no visible ancestor for an unknown message", () => {
    assert.isNull(Conversation.nearestVisible(Conversation.empty, MessageId.make("unknown")))
  })

  it("never brings back a retracted root, and finds no visible ancestor for it", () => {
    const retracted = ReferenceThread.push(
      Conversation.MessagesRetracted.make({ messageIds: [prompt], reason: "superseded" })
    )(running)
    const entry = Option.getOrThrow(Record.get(running.state.conversation.messages, prompt))
    const resettled = ReferenceThread.push(Conversation.MessageSettled.make({ message: entry.message }))(retracted)

    assert.isNull(Conversation.nearestVisible(retracted.state.conversation, prompt))
    assert.deepStrictEqual(resettled.state.conversation, retracted.state.conversation)
  })

  it("keeps the active leaf when a branch selects a message that is not visible", () => {
    const selected = ReferenceThread.selectBranch(MessageId.make("unknown"))(running)

    assert.strictEqual(selected.state.conversation.activeLeaf, running.state.conversation.activeLeaf)
  })

  it("orders siblings by creation time, then by id", () => {
    const conversation = Array.reduce(["b", "a", "c"], ReferenceThread.newThread(thread), (draft, id) =>
      ReferenceThread.push(sibling(id))(draft)
    ).state.conversation

    assert.deepStrictEqual(
      Conversation.siblings(conversation, MessageId.make("c")).map((entry) => entry.message.id),
      ["a", "b", "c"]
    )
  })
})
