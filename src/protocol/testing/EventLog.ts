import { Arbitrary, Array, Option, Schema } from "effect"
import type { MessageId, TurnId } from "../Ids.ts"
import { MessageId as MessageIdSchema, Sequence } from "../Ids.ts"
import * as Run from "../Run.ts"
import { type ThreadEvent, ThreadEventBody } from "../ThreadEvent.ts"
import { PersistentThreadId } from "../ThreadId.ts"
import * as ThreadState from "../ThreadState.ts"
import * as Reference from "./ReferenceThread.ts"

const Pick = Schema.Int.check(Schema.isBetween({ minimum: 0, maximum: 7 }))

const Words = Schema.Literals(["hi", "more", "again", "why?", "ok", ""])

export const Step = Schema.Union([
  Schema.TaggedStruct("Send", { mode: Schema.Literals(["queue", "steer"]), text: Words }),
  Schema.TaggedStruct("Edit", { pick: Pick, text: Words }),
  Schema.TaggedStruct("Stop", { queue: Schema.Literals(["hold", "clear", "continue"]) }),
  Schema.TaggedStruct("ResumeQueue", {}),
  Schema.TaggedStruct("Respond", { pick: Pick }),
  Schema.TaggedStruct("Regenerate", { pick: Pick }),
  Schema.TaggedStruct("Select", { pick: Pick }),
  Schema.TaggedStruct("Stream", { text: Words }),
  Schema.TaggedStruct("SettleReply", {}),
  Schema.TaggedStruct("Supersede", {}),
  Schema.TaggedStruct("DropPreview", {}),
  Schema.TaggedStruct("OpenRequest", { kind: Schema.Literals(["Permission", "Question", "Plan"]) }),
  Schema.TaggedStruct("Withdraw", { pick: Pick }),
  Schema.TaggedStruct("Finish", { outcome: Schema.Literals(["Completed", "Failed", "LimitReached"]) }),
  Schema.TaggedStruct("Retitle", { title: Words }),
  Schema.TaggedStruct("UpdateAppContext", { text: Words }),
  Schema.TaggedStruct("LoseFile", {})
]).pipe(Schema.toTaggedUnion("_tag"))

export type Step = typeof Step.Type

const outcomes: Readonly<Record<"Completed" | "Failed" | "LimitReached", Run.TurnOutcome>> = {
  Completed: Run.TurnOutcome.cases.Completed.make({}),
  Failed: Run.TurnOutcome.cases.Failed.make({ message: "the model failed", retryable: true }),
  LimitReached: Run.TurnOutcome.cases.LimitReached.make({ limit: "modelSteps" })
}

const sendFrom =
  (step: typeof Step.cases.Send.Type): Reference.Decision =>
  (draft) =>
    Reference.send({
      id: MessageIdSchema.make(Reference.uuidAt((draft.state.cursor ?? 0) + 1)),
      parts: [{ type: "text", text: step.text }],
      parentId: Option.none(),
      mode: step.mode,
      settings: {}
    })(draft)

type Move = { readonly origin: Reference.Origin; readonly decision: Reference.Decision }

const byPerson = (decision: Reference.Decision): Move => ({ origin: Reference.personOrigin(null), decision })

const byAgent = (decision: Reference.Decision): Move => ({ origin: Reference.agentOrigin, decision })

const moveOf = (step: Step): Move =>
  Step.match(step, {
    Send: (send) => byPerson(sendFrom(send)),
    Edit: (edit) => byPerson(Reference.editPicked(edit)),
    Stop: ({ queue }) => byPerson(Reference.stop(queue)),
    ResumeQueue: () => byPerson(Reference.resumeQueue),
    Respond: ({ pick }) => byPerson(Reference.respondTo(pick)),
    Regenerate: ({ pick }) => byPerson(Reference.regeneratePicked(pick)),
    Select: ({ pick }) => byPerson(Reference.selectPicked(pick)),
    Stream: ({ text }) => byAgent(Reference.streamPreview(text)),
    SettleReply: () => byAgent(Reference.settleReply),
    Supersede: () => byAgent(Reference.supersede),
    DropPreview: () => byAgent(Reference.dropPreview),
    OpenRequest: ({ kind }) => byAgent(Reference.openRequestOfKind(kind)),
    Withdraw: ({ pick }) => byAgent(Reference.withdraw(pick)),
    Finish: ({ outcome }) => byAgent(Reference.finishTurn(outcomes[outcome])),
    Retitle: ({ title }) => byAgent(Reference.retitle(title)),
    UpdateAppContext: ({ text }) => byAgent(Reference.updateAppContext(text)),
    LoseFile: () => byAgent(Reference.loseFile)
  })

const played = (draft: Reference.Draft, step: Step): Reference.Draft => {
  const move = moveOf(step)
  const decided = Reference.decide(draft.state, move.origin, move.decision)

  return { ...decided, events: [...draft.events, ...decided.events] }
}

export const threadId = PersistentThreadId.make("thread-generated")

export const logFrom = (steps: ReadonlyArray<Step>): ReadonlyArray<ThreadEvent> =>
  Array.reduce(steps, Reference.newThread(threadId), played).events

const Length = Schema.Literals([5, 20, 40, 80])

const step = Arbitrary.schema(Step)

export const steps = Arbitrary.flatMap(Arbitrary.schema(Length), (length) =>
  Arbitrary.all(Array.makeBy(length, () => step))
)

export const arbitrary: Arbitrary.Arbitrary<ReadonlyArray<ThreadEvent>> = Arbitrary.map(steps, logFrom)

export const initial = ThreadState.empty(threadId)

export const replayAll = (log: ReadonlyArray<ThreadEvent>): ThreadState.ThreadState => ThreadState.replay(initial, log)

export const prefix = (log: ReadonlyArray<ThreadEvent>, cursor: number): ReadonlyArray<ThreadEvent> =>
  log.filter((event) => event.seq <= cursor)

export const after = (log: ReadonlyArray<ThreadEvent>, cursor: number): ReadonlyArray<ThreadEvent> =>
  log.filter((event) => event.seq > cursor)

const finishedIds = (event: ThreadEvent): ReadonlyArray<MessageId> =>
  ThreadEventBody.matchOrElse(
    event.body,
    {
      MessageSettled: ({ message }) => [message.id],
      MessagesRetracted: ({ messageIds }) => messageIds,
      PreviewDropped: ({ messageIds }) => messageIds
    },
    () => []
  )

const endedTurn = (event: ThreadEvent): ReadonlyArray<TurnId> =>
  ThreadEventBody.matchOrElse(event.body, { TurnEnded: ({ turnId }) => [turnId] }, () => [])

const previewStart = (event: ThreadEvent): ReadonlyArray<readonly [MessageId, TurnId]> =>
  ThreadEventBody.matchOrElse(
    event.body,
    { PreviewStarted: ({ messageId, turnId }) => [[messageId, turnId] as const] },
    () => []
  )

const previewMessage = (event: ThreadEvent): Option.Option<MessageId> =>
  ThreadEventBody.matchOrElse(
    event.body,
    {
      PreviewStarted: ({ messageId }) => Option.some(messageId),
      PreviewStreamed: ({ messageId }) => Option.some(messageId)
    },
    () => Option.none()
  )

export const compact = (log: ReadonlyArray<ThreadEvent>): ReadonlyArray<ThreadEvent> => {
  const finished = new Set(log.flatMap(finishedIds))
  const ended = new Set(log.flatMap(endedTurn))
  const turnOf = new Map(log.flatMap(previewStart))
  const turnEnded = (id: MessageId): boolean =>
    Option.exists(Option.fromUndefinedOr(turnOf.get(id)), (turnId) => ended.has(turnId))
  const removable = (id: MessageId): boolean => finished.has(id) || turnEnded(id)

  return log.filter((event) =>
    Option.match(previewMessage(event), { onNone: () => true, onSome: (id) => !removable(id) })
  )
}

export const redelivered = (
  log: ReadonlyArray<ThreadEvent>,
  picks: ReadonlyArray<number>
): ReadonlyArray<ThreadEvent> =>
  log.flatMap((event, index) =>
    Option.match(Array.get(picks, index), {
      onNone: () => [event],
      onSome: (pick) => [event, ...Option.toArray(Array.get(log, Math.abs(pick) % (index + 1)))]
    })
  )

const stepAt = (gaps: ReadonlyArray<number>, index: number): number =>
  1 + (Math.abs(Option.getOrElse(Array.get(gaps, index), () => 0)) % 5)

export const renumbered = (log: ReadonlyArray<ThreadEvent>, gaps: ReadonlyArray<number>): ReadonlyArray<ThreadEvent> =>
  Array.zipWith(
    log,
    Array.scan(
      log.map((_, index) => stepAt(gaps, index)),
      0,
      (sum, gap) => sum + gap
    ).slice(1),
    (event, seq) => ({ ...event, seq: Sequence.make(seq) })
  )
