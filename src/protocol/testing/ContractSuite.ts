import { Array, Effect, Fiber, Option, Record, Redacted, Schema, Stream } from "effect"
import * as Conversation from "../Conversation.ts"
import { ClientMessageId, CommandId, type MessageId, type RequestId, Sequence } from "../Ids.ts"
import { Author } from "../Message.ts"
import type { UserPart } from "../MessagePart.ts"
import {
  CursorExpired,
  QueueItemStarted,
  RequestClosed,
  RequestMismatch,
  ThreadIsGhost,
  ThreadNotFound
} from "../ProtocolError.ts"
import * as Requests from "../Requests.ts"
import { QueueEdit, type SendMode, TurnAccepted, TurnDisposition } from "../Rpcs.ts"
import type { GhostBranching } from "../ServerInfo.ts"
import { ThreadEvent, ThreadEventBody, ThreadStreamItem } from "../ThreadEvent.ts"
import { GhostThreadId, PersistentThreadId, type ThreadId } from "../ThreadId.ts"
import { ThreadAction } from "../ThreadList.ts"
import * as ThreadState from "../ThreadState.ts"
import { ContractHarness } from "./ContractHarness.ts"
import * as LogRules from "./LogRules.ts"
import { permissionBody, personActor, uuidAt } from "./ReferenceThread.ts"

type Brand = { readonly brand: unique symbol }

export class ContractViolation extends Schema.TaggedError<ContractViolation, Brand>(
  "chat-primitives/protocol/testing/ContractViolation"
)("ContractViolation", { rule: Schema.String, detail: Schema.String }) {}

export type Check = {
  readonly rule: string
  readonly name: string
  readonly run: Effect.Effect<void, ContractViolation, ContractHarness>
}

const isViolation = Schema.is(ContractViolation)

const check = <E>(input: {
  readonly rule: string
  readonly name: string
  readonly run: Effect.Effect<void, E, ContractHarness>
}): Check => ({
  rule: input.rule,
  name: input.name,
  run: Effect.mapError(input.run, (error) =>
    isViolation(error) ? error : new ContractViolation({ rule: input.rule, detail: `failed: ${String(error)}` })
  )
})

const expect = (rule: string, holds: boolean, detail: string): Effect.Effect<void, ContractViolation> =>
  holds ? Effect.void : Effect.fail(new ContractViolation({ rule, detail }))

const failureOf = <A, E, R>(effect: Effect.Effect<A, E, R>): Effect.Effect<Option.Option<E>, never, R> =>
  Effect.option(Effect.flip(effect))

const expectFailure = <E>(input: {
  readonly rule: string
  readonly failure: Option.Option<E>
  readonly is: (error: unknown) => boolean
  readonly detail: string
}): Effect.Effect<void, ContractViolation> => expect(input.rule, Option.exists(input.failure, input.is), input.detail)

const persistent = PersistentThreadId.make("contract-thread")

const otherPersistent = PersistentThreadId.make("contract-fork")

const ghost = GhostThreadId.make("ghost_00000000-0000-4000-8000-0000000000aa")

const commandAt = (n: number): CommandId => CommandId.make(uuidAt(1000 + n))

const messageAt = (n: number): MessageId => ClientMessageId.make(uuidAt(2000 + n))

const words = (text: string): Array.NonEmptyReadonlyArray<UserPart> => [{ type: "text", text }]

const createCommands: Readonly<Record<ThreadId, CommandId>> = {
  [persistent]: commandAt(900),
  [otherPersistent]: commandAt(901),
  [ghost]: commandAt(902)
}

const create = Effect.fn("ContractSuite.create")(function* (threadId: ThreadId) {
  const { client } = yield* ContractHarness
  yield* client.createThread({
    commandId: Option.getOrElse(Record.get(createCommands, threadId), () => commandAt(903)),
    threadId
  })
})

const send = Effect.fn("ContractSuite.send")(function* (input: {
  readonly threadId: ThreadId
  readonly n: number
  readonly mode: typeof SendMode.Type
  readonly parentId?: MessageId
}) {
  const { client } = yield* ContractHarness
  return yield* client.send({
    commandId: commandAt(input.n),
    threadId: input.threadId,
    messageId: messageAt(input.n),
    parts: words(`message ${input.n}`),
    mode: input.mode,
    settings: {},
    ...(input.parentId === undefined ? {} : { parentId: input.parentId })
  })
})

const snapshot = Effect.fn("ContractSuite.snapshot")(function* (threadId: ThreadId) {
  const { client } = yield* ContractHarness
  return yield* client.snapshot({ threadId })
})

const events = (items: ReadonlyArray<ThreadStreamItem>): ReadonlyArray<ThreadEvent> =>
  items.filter(ThreadStreamItem.guards.Event)

const headOf = (state: ThreadState.ThreadState): number => state.cursor ?? 0

const subscribed = Effect.fn("ContractSuite.subscribed")(function* (input: {
  readonly threadId: ThreadId
  readonly after?: Sequence
  readonly count: number
}) {
  const { client } = yield* ContractHarness
  const items = yield* client
    .subscribe({ threadId: input.threadId, ...(input.after === undefined ? {} : { after: input.after }) })
    .pipe(Stream.take(input.count), Stream.runCollect)

  return events(items)
})

const logOf = (threadId: ThreadId) =>
  Effect.flatMap(snapshot(threadId), (state) => subscribed({ threadId, count: headOf(state) }))

const openRequestsOf = (threadId: ThreadId) => Effect.map(snapshot(threadId), openRequestIds)

const encodedLog = Schema.encodeEffect(Schema.fromJsonString(Schema.Array(ThreadEvent)))

const encodedState = Schema.encodeEffect(Schema.fromJsonString(ThreadState.ThreadState))

const sameEvents = Schema.toEquivalence(Schema.Array(ThreadEvent))

const sameState = Schema.toEquivalence(ThreadState.ThreadState)

const sameAcceptance = Schema.toEquivalence(TurnAccepted)

const describeViolations = (violations: ReadonlyArray<LogRules.Violation>): string =>
  violations.map((violation) => `${violation.rule} at ${violation.seq}: ${violation.detail}`).join("; ")

const lastAgentReply = (state: ThreadState.ThreadState): Option.Option<MessageId> =>
  Option.map(
    Array.findLast(Conversation.path(state.conversation), (entry) => Author.guards.Agent(entry.message.author)),
    (entry) => entry.message.id
  )

const openRequestIds = (state: ThreadState.ThreadState): ReadonlyArray<RequestId> =>
  Record.values(state.requests.entries)
    .filter(Requests.isOpen)
    .map((entry) => entry.request.id)

const allow = Requests.RequestResponse.cases.Allow.make({ remember: null })

const answeredTurn = Effect.fn("ContractSuite.answeredTurn")(function* (threadId: ThreadId) {
  const { agent } = yield* ContractHarness
  yield* create(threadId)
  yield* send({ threadId, n: 1, mode: "queue" })
  yield* agent.streamPreview(threadId, "thinking")
  yield* agent.finishTurn(threadId)
})

const session = Effect.fn("ContractSuite.session")(function* (threadId: ThreadId) {
  const { agent, client } = yield* ContractHarness
  yield* answeredTurn(threadId)
  yield* send({ threadId, n: 2, mode: "queue" })
  yield* send({ threadId, n: 3, mode: "queue" })
  yield* send({ threadId, n: 4, mode: "steer" })
  yield* agent.streamPreview(threadId, "working")
  yield* agent.openRequest(threadId, permissionBody)
  const requestIds = yield* openRequestsOf(threadId)
  yield* Effect.forEach(requestIds, (requestId, index) =>
    client.respond({ commandId: commandAt(100 + index), threadId, requestId, response: allow, by: personActor })
  )
  yield* agent.finishTurn(threadId)
  yield* agent.finishTurn(threadId)
})

const snapshotIsReplay = Effect.gen(function* () {
  yield* session(persistent)
  const log = yield* logOf(persistent)
  const state = yield* snapshot(persistent)
  const replayed = ThreadState.replay(ThreadState.empty(persistent), log)
  yield* expect("S1", sameState(replayed, state), "snapshot differs from the replayed log")
})

const logKeepsRules = Effect.gen(function* () {
  yield* session(persistent)
  const log = yield* logOf(persistent)
  const violations = LogRules.check(log)
  yield* expect("S5", violations.length === 0, describeViolations(violations))
})

const resumesFromEveryCursor = Effect.gen(function* () {
  yield* session(persistent)
  const log = yield* logOf(persistent)
  yield* Effect.forEach(Array.range(0, log.length), (after) =>
    Effect.flatMap(
      subscribed({ threadId: persistent, after: Sequence.make(after), count: log.length - after }),
      (resumed) => expect("S2", sameEvents(resumed, log.slice(after)), `resume after ${after} differs from the log`)
    )
  )
})

const resumesIntoLiveEvents = Effect.gen(function* () {
  yield* create(persistent)
  const head = yield* Effect.map(snapshot(persistent), headOf)
  const live = yield* Effect.forkChild(subscribed({ threadId: persistent, after: Sequence.make(head), count: 1 }))
  yield* send({ threadId: persistent, n: 1, mode: "queue" })
  const delivered = yield* Fiber.join(live)
  yield* expect("S2", delivered.length === 1, "no live event arrived")
  yield* expect(
    "S2",
    delivered.every((event) => event.seq > head),
    "a live event repeated an earlier seq"
  )
})

const expiredCursorFailsFirst = Effect.gen(function* () {
  yield* create(persistent)
  const head = yield* Effect.map(snapshot(persistent), headOf)
  const expired = yield* failureOf(subscribed({ threadId: persistent, after: Sequence.make(head + 5), count: 1 }))
  const missing = yield* failureOf(subscribed({ threadId: otherPersistent, count: 1 }))
  yield* expectFailure({
    rule: "S3",
    failure: expired,
    is: Schema.is(CursorExpired),
    detail: "a cursor past head did not fail"
  })
  yield* expectFailure({
    rule: "S3",
    failure: missing,
    is: Schema.is(ThreadNotFound),
    detail: "an unknown thread did not fail"
  })
})

const commandsAreIdempotent = Effect.gen(function* () {
  yield* create(persistent)
  const first = yield* send({ threadId: persistent, n: 1, mode: "queue" })
  const head = yield* Effect.map(snapshot(persistent), headOf)
  const again = yield* send({ threadId: persistent, n: 1, mode: "queue" })
  const headAfter = yield* Effect.map(snapshot(persistent), headOf)
  yield* expect("S4", sameAcceptance(first, again), "a repeated command answered differently")
  yield* expect("S4", headAfter === head, "a repeated command logged events")
})

const isQueueChangeNaming =
  (messageId: MessageId) =>
  (event: ThreadEvent): boolean =>
    ThreadEventBody.guards.QueueChanged(event.body) && event.body.items.some((item) => item.id === messageId)

const queueAndSteer = Effect.gen(function* () {
  const { client } = yield* ContractHarness
  yield* create(persistent)
  const started = yield* send({ threadId: persistent, n: 1, mode: "queue" })
  const steered = yield* send({ threadId: persistent, n: 2, mode: "steer" })
  const queued = yield* send({ threadId: persistent, n: 3, mode: "queue" })
  const log = yield* logOf(persistent)
  const editStarted = yield* failureOf(
    client.editQueue({
      commandId: commandAt(10),
      threadId: persistent,
      edit: QueueEdit.cases.Remove.make({ id: messageAt(1) })
    })
  )
  yield* expect("S6", TurnDisposition.guards.Started(started.disposition), "an idle send did not start a turn")
  yield* expect("S6", TurnDisposition.guards.Steered(steered.disposition), "a steer was not taken into the turn")
  yield* expect("S6", TurnDisposition.guards.Queued(queued.disposition), "a send during a turn was not queued")
  yield* expect("S6", !log.some(isQueueChangeNaming(messageAt(2))), "a steer appeared in the queue")
  yield* expectFailure({
    rule: "S6",
    failure: editStarted,
    is: Schema.is(QueueItemStarted),
    detail: "editing a started item did not fail QueueItemStarted"
  })
})

const startsHeldItem = (state: ThreadState.ThreadState): boolean =>
  state.run.openTurn?.answers.includes(messageAt(2)) === true

const holdKeepsQueue = Effect.gen(function* () {
  const { client } = yield* ContractHarness
  yield* create(persistent)
  yield* send({ threadId: persistent, n: 1, mode: "queue" })
  yield* send({ threadId: persistent, n: 2, mode: "queue" })
  yield* client.stop({ commandId: commandAt(10), threadId: persistent, queue: "hold" })
  const held = yield* snapshot(persistent)
  yield* client.resumeQueue({ commandId: commandAt(11), threadId: persistent })
  const resumed = yield* snapshot(persistent)
  yield* expect("S6", held.run.openTurn === null, "stop left the turn open")
  yield* expect(
    "S6",
    held.run.queue.some((item) => item.id === messageAt(2)),
    "hold started or dropped the queue"
  )
  yield* expect("S6", startsHeldItem(resumed), "resumeQueue did not start the held item")
})

const secretRequest = Requests.RequestBody.cases.Secret.make({ label: "API key", reason: "to call the service" })

const secretNeverLogged = Effect.gen(function* () {
  const { agent, client } = yield* ContractHarness
  const secret = "contract-secret-6f1d0c"
  yield* create(persistent)
  yield* send({ threadId: persistent, n: 1, mode: "queue" })
  yield* agent.openRequest(persistent, secretRequest)
  const requestIds = yield* openRequestsOf(persistent)
  yield* Effect.forEach(requestIds, (requestId) =>
    client.provideSecret({
      commandId: commandAt(10),
      threadId: persistent,
      requestId,
      value: Redacted.make(secret),
      by: personActor
    })
  )
  const log = yield* Effect.flatMap(logOf(persistent), encodedLog)
  const state = yield* Effect.flatMap(snapshot(persistent), encodedState)
  const stillOpen = yield* openRequestsOf(persistent)
  yield* expect("S7", requestIds.length === 1, "no secret request was opened")
  yield* expect("S7", !log.includes(secret), "the secret reached the log")
  yield* expect("S7", !state.includes(secret), "the secret reached the snapshot")
  yield* expect("S7", stillOpen.length === 0, "the secret request stayed open")
})

const respondTwice = Effect.fn("ContractSuite.respondTwice")(function* (requestId: RequestId) {
  const { client } = yield* ContractHarness
  yield* client.respond({ commandId: commandAt(10), threadId: persistent, requestId, response: allow, by: personActor })
  const twice = yield* failureOf(
    client.respond({ commandId: commandAt(11), threadId: persistent, requestId, response: allow, by: personActor })
  )
  yield* expectFailure({
    rule: "S5",
    failure: twice,
    is: Schema.is(RequestClosed),
    detail: "a second response did not fail RequestClosed"
  })
})

const respondOnce = Effect.gen(function* () {
  const { agent } = yield* ContractHarness
  yield* create(persistent)
  yield* send({ threadId: persistent, n: 1, mode: "queue" })
  yield* agent.openRequest(persistent, permissionBody)
  const permissions = yield* openRequestsOf(persistent)
  yield* expect("S5", permissions.length === 1, "no request was opened")
  yield* Effect.forEach(permissions, respondTwice)
})

const isMismatch = (failure: Option.Option<unknown>): boolean => Option.exists(failure, Schema.is(RequestMismatch))

const mismatchRefused = Effect.gen(function* () {
  const { agent, client } = yield* ContractHarness
  yield* create(persistent)
  yield* send({ threadId: persistent, n: 1, mode: "queue" })
  yield* agent.openRequest(persistent, Requests.RequestBody.cases.Plan.make({ plan: "Do it", editable: false }))
  const requestIds = yield* openRequestsOf(persistent)
  const failures = yield* Effect.forEach(requestIds, (requestId) =>
    failureOf(
      client.respond({ commandId: commandAt(10), threadId: persistent, requestId, response: allow, by: personActor })
    )
  )
  yield* expect("S5", requestIds.length === 1, "no request was opened")
  yield* expect("S5", failures.every(isMismatch), "a response of the wrong kind was accepted")
})

const isRetractionNaming =
  (messageId: MessageId) =>
  (event: ThreadEvent): boolean =>
    ThreadEventBody.guards.MessagesRetracted(event.body) && event.body.messageIds.includes(messageId)

const retractionOutsideTurnDropped = Effect.gen(function* () {
  const { agent } = yield* ContractHarness
  yield* answeredTurn(persistent)
  const earlier = yield* Effect.map(snapshot(persistent), lastAgentReply)
  yield* send({ threadId: persistent, n: 2, mode: "queue" })
  yield* agent.supersede(persistent, Option.toArray(earlier))
  const log = yield* logOf(persistent)
  const state = yield* snapshot(persistent)
  yield* expect("S9", Option.isSome(earlier), "the first turn left no reply")
  yield* expect(
    "S9",
    !Option.exists(earlier, (id) => log.some(isRetractionNaming(id))),
    "a retraction named a message of an earlier turn"
  )
  yield* expect(
    "S9",
    Option.exists(earlier, (id) => Conversation.isVisible(state.conversation, id)),
    "the earlier reply stopped being visible"
  )
})

const ghostRefusesForkAndShare = Effect.gen(function* () {
  const { client } = yield* ContractHarness
  yield* answeredTurn(ghost)
  const forked = yield* failureOf(
    client.fork({ commandId: commandAt(10), threadId: ghost, atMessageId: messageAt(1), newThreadId: otherPersistent })
  )
  const shared = yield* failureOf(
    client.threadAction({
      commandId: commandAt(11),
      threadId: ghost,
      action: ThreadAction.cases.Share.make({ expiresAt: null })
    })
  )
  yield* expectFailure({ rule: "S10", failure: forked, is: Schema.is(ThreadIsGhost), detail: "a ghost thread forked" })
  yield* expectFailure({ rule: "S10", failure: shared, is: Schema.is(ThreadIsGhost), detail: "a ghost thread shared" })
})

const isGhostRefusal = (failure: Option.Option<unknown>): boolean => Option.exists(failure, Schema.is(ThreadIsGhost))

const branchingAttempts = Effect.fn("ContractSuite.branchingAttempts")(function* (reply: MessageId) {
  const { client } = yield* ContractHarness
  const attempts: ReadonlyArray<Option.Option<unknown>> = [
    yield* failureOf(client.regenerate({ commandId: commandAt(20), threadId: ghost, messageId: reply, settings: {} })),
    yield* failureOf(client.selectBranch({ commandId: commandAt(21), threadId: ghost, leafId: messageAt(1) })),
    yield* failureOf(send({ threadId: ghost, n: 22, mode: "queue", parentId: messageAt(1) }))
  ]

  return attempts
})

const refusalsFollow = (ghostBranching: GhostBranching, attempts: ReadonlyArray<Option.Option<unknown>>): boolean =>
  ghostBranching === "refused" ? attempts.every(isGhostRefusal) : !attempts.some(isGhostRefusal)

const ghostBranchingFollowsServerInfo = Effect.gen(function* () {
  const { client } = yield* ContractHarness
  const info = yield* client.serverInfo()
  yield* answeredTurn(ghost)
  const before = yield* snapshot(ghost)
  const reply = lastAgentReply(before)
  const attempts = yield* Effect.forEach(Option.toArray(reply), branchingAttempts)
  const after = yield* snapshot(ghost)
  const mode = info.capabilities.ghostBranching
  yield* expect("S10", Option.isSome(reply), "the ghost turn left no reply")
  yield* expect("S10", refusalsFollow(mode, attempts.flat()), `ghost branching did not follow "${mode}"`)
  yield* expect("S10", mode === "full" || headOf(after) === headOf(before), "a refused branch logged events")
})

const ghostGoneAfterRestart = Effect.gen(function* () {
  const { restart } = yield* ContractHarness
  yield* create(ghost)
  yield* create(persistent)
  yield* restart
  const lost = yield* failureOf(snapshot(ghost))
  const kept = yield* failureOf(snapshot(persistent))
  yield* expectFailure({
    rule: "S10",
    failure: lost,
    is: Schema.is(ThreadNotFound),
    detail: "a ghost thread survived a restart"
  })
  yield* expect("S10", Option.isNone(kept), "a persistent thread was lost in a restart")
})

export const checks: ReadonlyArray<Check> = [
  check({ rule: "S1", name: "snapshot equals the replay of its log", run: snapshotIsReplay }),
  check({ rule: "S5", name: "the log keeps the turn, queue and retraction rules", run: logKeepsRules }),
  check({ rule: "S2", name: "subscribe resumes exactly from every cursor", run: resumesFromEveryCursor }),
  check({ rule: "S2", name: "subscribe continues into live events", run: resumesIntoLiveEvents }),
  check({ rule: "S3", name: "a cursor past head fails before any element", run: expiredCursorFailsFirst }),
  check({ rule: "S4", name: "a repeated command has one effect and the same answer", run: commandsAreIdempotent }),
  check({ rule: "S6", name: "sends start, steer or queue and steers never queue", run: queueAndSteer }),
  check({ rule: "S6", name: "stop with hold keeps the queue until resumeQueue", run: holdKeepsQueue }),
  check({ rule: "S7", name: "a provided secret never reaches the log or snapshot", run: secretNeverLogged }),
  check({ rule: "S5", name: "a request takes one response", run: respondOnce }),
  check({ rule: "S5", name: "a response of the wrong kind is refused", run: mismatchRefused }),
  check({ rule: "S9", name: "a retraction outside the open turn is dropped", run: retractionOutsideTurnDropped }),
  check({ rule: "S10", name: "a ghost thread refuses fork and share", run: ghostRefusesForkAndShare }),
  check({ rule: "S10", name: "ghost branching follows serverInfo", run: ghostBranchingFollowsServerInfo }),
  check({ rule: "S10", name: "a ghost thread is gone after a restart", run: ghostGoneAfterRestart })
]
