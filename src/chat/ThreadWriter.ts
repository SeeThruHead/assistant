import { Actor, Conversation, Cost, Ids, MessagePart, ProtocolError, Requests, Rpcs, Run, ThreadEvent, ThreadId, ThreadMeta, ThreadState } from "../protocol/index.ts"
import {
  Array,
  Cause,
  Context,
  DateTime,
  Deferred,
  Effect,
  Exit,
  FiberMap,
  HashMap,
  Layer,
  Option,
  Record,
  Ref,
  Schema,
  Scope,
  Semaphore,
  Stream,
  SynchronizedRef
} from "effect"
import { SecureRandom } from "effect/crypto"
import { AgentOptions } from "../agent/AgentOptions.ts"
import { AssistantConfig } from "../config/AssistantConfig.ts"
import { GhostHomes } from "../session/GhostHomes.ts"
import { ElicitationDecision, type ElicitationRequest, PermissionDecision, type PermissionRequest } from "../session/SessionRequests.ts"
import { SessionStart } from "../session/SessionStart.ts"
import { type SessionPrompt, ThreadSessions } from "../session/ThreadSessions.ts"
import { MessageAnchors } from "../thread/MessageAnchors.ts"
import { ThreadEventLog } from "../thread/ThreadEventLog.ts"
import { type CurrentDefinition, ToolDefinitions } from "../tools/ToolDefinitions.ts"
import { ToolGrants } from "../tools/ToolGrants.ts"
import { ToolIdentities } from "../tools/ToolIdentities.ts"
import { ChatRequests, type PermissionBody } from "./ChatRequests.ts"
import { PendingSteers } from "./PendingSteers.ts"
import { QueueEdits } from "./QueueEdits.ts"
import { ThreadRecovery } from "./ThreadRecovery.ts"
import { type Answer, type Caller, type CallerSteer, TurnBodies } from "./TurnBodies.ts"
import { type TurnEnd, type TurnFrames, TurnTranslator } from "./TurnTranslator.ts"

export type { Caller } from "./TurnBodies.ts"

type ThreadEventBodies = ReadonlyArray<ThreadEvent.ThreadEventBody>

type ThreadSession = Effect.Success<ReturnType<ThreadSessions["Service"]["session"]>>

type TurnPlan = {
  readonly turnId: Ids.TurnId
  readonly answers: Array.NonEmptyReadonlyArray<Answer>
  readonly session: ThreadSession
  readonly prompt: Option.Option<SessionPrompt>
  readonly stopDeadline: Deferred.Deferred<void>
}

type LiveTurn = {
  readonly plan: TurnPlan
  readonly stop: Option.Option<{ readonly survivors: ReadonlyArray<typeof Ids.ClientMessageId.Type> }>
}

type ThreadRuntime = {
  readonly threadId: ThreadId.ThreadId
  readonly exclusive: Semaphore.Semaphore
  readonly live: Ref.Ref<Option.Option<LiveTurn>>
  readonly steers: Ref.Ref<Record<typeof Ids.ClientMessageId.Type, CallerSteer>>
  readonly heldBySession: Ref.Ref<ReadonlyArray<typeof Ids.ClientMessageId.Type>>
  readonly waiting: Ref.Ref<HashMap.HashMap<Ids.RequestId, Deferred.Deferred<Requests.RequestResponse>>>
  readonly sessionCost: Ref.Ref<number>
  readonly environment: Record<string, string>
  readonly scope: Scope.Closeable
}

type TurnProgress = { readonly frames: TurnFrames; readonly ended: Option.Option<TurnEnd> }

type Stop = { readonly commandId: Ids.CommandId; readonly threadId: ThreadId.ThreadId; readonly queue: "hold" | "clear" | "continue"; readonly caller: Caller }

const [Started, Queued, Steered] = Rpcs.TurnDisposition.members

const [, InterruptedOutcome, FailedOutcome] = Run.TurnOutcome.members

const stopGrace = "15 seconds"

const [Responded] = Requests.Resolution.members

const [, DenyResponse] = Requests.RequestResponse.members

const defaultSettings: ThreadMeta.ThreadSettings = { values: {}, privacyFloor: "any", redaction: "off" }

const encodeAccepted = Schema.encodeSync(Rpcs.TurnAccepted)

const decodeAccepted = Schema.decodeUnknownEffect(Rpcs.TurnAccepted)

const withdrawnResponse = DenyResponse.make({ message: "The request was withdrawn.", interrupt: false })

const queueChanged = (items: ReadonlyArray<Run.QueueItem>, held: boolean) => Run.QueueChanged.make({ items, held })

const isGhost = Schema.is(ThreadId.GhostThreadId)

const startedAs = (answer: Answer) => (turnId: Ids.TurnId): Rpcs.TurnAccepted => ({ messageId: answer.id, disposition: Started.make({ turnId }) })

const usdCost = (amount: number): Cost.Cost => ({ amount, currency: "USD", estimated: false })

const outcomeOf = (live: LiveTurn, progress: TurnProgress, failure: Option.Option<string>): Run.TurnOutcome => {
  if (Option.isSome(live.stop)) return InterruptedOutcome.make({ by: "person" })
  if (Option.isSome(failure)) return FailedOutcome.make({ message: failure.value, retryable: true })

  return Option.match(progress.ended, {
    onNone: () => FailedOutcome.make({ message: "The turn ended without a result.", retryable: true }),
    onSome: (end) => end.outcome
  })
}

export class ThreadWriter extends Context.Service<ThreadWriter, {
  createThread(command: {
    readonly commandId: Ids.CommandId
    readonly threadId: ThreadId.ThreadId
    readonly settings?: ThreadMeta.ThreadSettings
    readonly caller: Caller
  }): Effect.Effect<void, ProtocolError.ThreadExists>
  send(command: Rpcs.SendTurn & { readonly caller: Caller }): Effect.Effect<Rpcs.TurnAccepted, ProtocolError.ThreadNotFound | ProtocolError.SendRejected>
  stop(command: Stop): Effect.Effect<void, ProtocolError.ThreadNotFound>
  resumeQueue(command: { readonly commandId: Ids.CommandId; readonly threadId: ThreadId.ThreadId; readonly caller: Caller }): Effect.Effect<void, ProtocolError.ThreadNotFound>
  editQueue(command: {
    readonly commandId: Ids.CommandId
    readonly threadId: ThreadId.ThreadId
    readonly edit: Rpcs.QueueEdit
    readonly caller: Caller
  }): Effect.Effect<void, ProtocolError.ThreadNotFound | ProtocolError.QueueItemStarted | ProtocolError.QueueItemNotFound>
  respond(command: {
    readonly commandId: Ids.CommandId
    readonly threadId: ThreadId.ThreadId
    readonly requestId: Ids.RequestId
    readonly response: Requests.RequestResponse
    readonly by: Actor.Actor
  }): Effect.Effect<void, ProtocolError.ThreadNotFound | ProtocolError.RequestClosed | ProtocolError.RequestMismatch | ProtocolError.NotAllowedToRespond>
  closeGhost(threadId: ThreadId.GhostThreadId): Effect.Effect<void>
  readonly recover: Effect.Effect<void>
}>()("sth-pocket/assistant/chat/ThreadWriter") {
  static readonly layer = Layer.effect(
    ThreadWriter,
    Effect.gen(function*() {
      const log = yield* ThreadEventLog
      const anchors = yield* MessageAnchors
      const sessions = yield* ThreadSessions
      const grants = yield* ToolGrants
      const definitions = yield* ToolDefinitions
      const pendingSteers = yield* PendingSteers
      const homes = yield* GhostHomes
      const config = yield* AssistantConfig
      const random = yield* SecureRandom.SecureRandom
      const writerScope = yield* Effect.scope
      const runs = yield* FiberMap.make<ThreadId.ThreadId>()
      const runtimes = yield* SynchronizedRef.make(HashMap.empty<ThreadId.ThreadId, ThreadRuntime>())

      const newSessionOptions = () => ({ ...AgentOptions.of(config), persistSession: true })

      const snapshot = (threadId: ThreadId.ThreadId) => Effect.orDie(log.snapshot(threadId))

      const appendAs = (runtime: ThreadRuntime, caller: Caller, bodies: ThreadEventBodies) =>
        bodies.length === 0
          ? Effect.void
          : Effect.asVoid(Effect.orDie(log.append({ threadId: runtime.threadId, device: caller.device, initiator: caller.initiator, bodies })))

      const commitAs = (runtime: ThreadRuntime, command: { readonly commandId: Ids.CommandId; readonly caller: Caller }, bodies: ThreadEventBodies, reply: Schema.Json) =>
        Effect.asVoid(Effect.orDie(log.commit({
          threadId: runtime.threadId,
          device: command.caller.device,
          initiator: command.caller.initiator,
          commandId: command.commandId,
          bodies,
          reply
        })))

      const repliedBefore = (command: { readonly threadId: ThreadId.ThreadId; readonly commandId: Ids.CommandId }) =>
        Effect.orDie(log.replyOf(command))

      const newTurnId = Effect.map(random.uuidV4(), (uuid) => Ids.TurnId.make(`turn_${uuid}`))

      const environmentOf = Effect.fnUntraced(function*(threadId: ThreadId.ThreadId, scope: Scope.Scope) {
        if (!isGhost(threadId)) return {}

        const home = yield* homes.home(threadId).pipe(Scope.provide(scope))

        return { ...home }
      })

      const acceptedSteers = Effect.fnUntraced(function*(threadId: ThreadId.ThreadId) {
        const stored = yield* Effect.orDie(pendingSteers.of(threadId))

        return Record.fromEntries(Array.map(stored, (steer): readonly [typeof Ids.ClientMessageId.Type, CallerSteer] => [steer.id, {
          parts: steer.parts,
          author: TurnTranslator.authorOf(steer.caller.initiator),
          caller: steer.caller
        }]))
      })

      const makeRuntime = Effect.fnUntraced(function*(threadId: ThreadId.ThreadId) {
        const scope = yield* Scope.fork(writerScope)
        const runtime: ThreadRuntime = {
          threadId,
          exclusive: yield* Semaphore.make(1),
          live: yield* Ref.make(Option.none<LiveTurn>()),
          steers: yield* Ref.make(yield* acceptedSteers(threadId)),
          heldBySession: yield* Ref.make<ReadonlyArray<typeof Ids.ClientMessageId.Type>>([]),
          waiting: yield* Ref.make(HashMap.empty<Ids.RequestId, Deferred.Deferred<Requests.RequestResponse>>()),
          sessionCost: yield* Ref.make(0),
          environment: yield* environmentOf(threadId, scope),
          scope
        }

        return runtime
      })

      const knownOrMade = Effect.fnUntraced(function*(known: HashMap.HashMap<ThreadId.ThreadId, ThreadRuntime>, threadId: ThreadId.ThreadId) {
        const existing = HashMap.get(known, threadId)

        if (Option.isSome(existing)) return [existing.value, known] as const

        const made = yield* makeRuntime(threadId)

        return [made, HashMap.set(known, threadId, made)] as const
      })

      const runtimeOf = (threadId: ThreadId.ThreadId) => SynchronizedRef.modifyEffect(runtimes, (known) => knownOrMade(known, threadId))

      const exclusively = <A, E>(threadId: ThreadId.ThreadId, work: (runtime: ThreadRuntime) => Effect.Effect<A, E>) =>
        Effect.flatMap(runtimeOf(threadId), (runtime) => runtime.exclusive.withPermit(work(runtime)))

      const createdThread = Effect.fnUntraced(function*(threadId: ThreadId.ThreadId) {
        const state = yield* snapshot(threadId)

        if (!state.meta.created) return yield* new ProtocolError.ThreadNotFound({ threadId })

        return state
      })

      const liveTurnId = (runtime: ThreadRuntime) =>
        Effect.map(Ref.get(runtime.live), Option.map((live) => live.plan.turnId))

      const withdrawIfOpen = (runtime: ThreadRuntime, requestId: Ids.RequestId) =>
        runtime.exclusive.withPermit(Effect.gen(function*() {
          const state = yield* snapshot(runtime.threadId)
          const live = yield* Ref.get(runtime.live)
          const reason = Option.isSome(Option.flatMap(live, (turn) => turn.stop)) ? "interrupted" : "turn-ended"

          yield* Ref.update(runtime.waiting, HashMap.remove(requestId))

          if (!TurnBodies.isOpenRequest(state, requestId)) return

          yield* appendAs(runtime, TurnBodies.server, [Requests.RequestWithdrawn.make({ requestId, reason })])
        }))

      const definitionChange = Effect.fnUntraced(function*(threadId: ThreadId.ThreadId, tool: MessagePart.ToolIdentity, current: CurrentDefinition) {
        const earlier = yield* Effect.orDie(grants.forOtherDefinition({ tool, toolDefinitionHash: current.hash, threadId }))

        return yield* Effect.transposeOption(Option.map(earlier, (grant) => definitions.changeSince(grant.toolDefinitionHash, current)))
      })

      const askPerson = Effect.fnUntraced(function*(
        runtime: ThreadRuntime,
        asking: { readonly request: PermissionRequest; readonly turnId: Ids.TurnId; readonly tool: MessagePart.ToolIdentity; readonly current: CurrentDefinition }
      ) {
        const { request, turnId, tool, current } = asking
        const requestId = ChatRequests.idOf(request)
        const answer = yield* Deferred.make<Requests.RequestResponse>()
        const at = yield* DateTime.now
        const definitionChanged = yield* definitionChange(runtime.threadId, tool, current)
        const opened = ChatRequests.permission({ request, turnId, tool, toolDefinitionHash: current.hash, definitionChanged, at })

        yield* runtime.exclusive.withPermit(Effect.andThen(
          Ref.update(runtime.waiting, HashMap.set(requestId, answer)),
          appendAs(runtime, TurnBodies.assistant, [Requests.RequestOpened.make({ request: opened })])
        ))

        const response = yield* Deferred.await(answer).pipe(Effect.onInterrupt(() => withdrawIfOpen(runtime, requestId)))

        return ChatRequests.decisionOf(response)
      })

      const permissionFor = (runtime: ThreadRuntime) =>
        Effect.fnUntraced(function*(request: PermissionRequest) {
          const tool = ToolIdentities.of(request.toolName, request.input)
          const current = yield* definitions.current(tool)
          const granted = yield* Effect.orDie(grants.matching({ tool, toolDefinitionHash: current.hash, threadId: runtime.threadId }))

          if (Option.isSome(granted)) return PermissionDecision.cases.Allow.make({})

          const turnId = yield* liveTurnId(runtime)

          return yield* Option.match(turnId, {
            onNone: () => Effect.succeed(PermissionDecision.cases.Deny.make({ message: "No turn is running.", interrupt: false })),
            onSome: (running) => askPerson(runtime, { request, turnId: running, tool, current })
          })
        })

      const requestsFor = (runtime: ThreadRuntime) => ({
        permission: permissionFor(runtime),
        elicitation: (_: ElicitationRequest) => Effect.succeed(ElicitationDecision.cases.Decline.make({}))
      })

      const sessionStart = Effect.fnUntraced(function*(runtime: ThreadRuntime, state: ThreadState.ThreadState, parentId: Ids.MessageId | null) {
        const isEdit = parentId !== state.conversation.activeLeaf

        if (isEdit) yield* sessions.close(runtime.threadId)

        if (parentId === null) return SessionStart.cases.Fresh.make({})

        const anchor = yield* Effect.orDie(anchors.anchorOf({ threadId: runtime.threadId, messageId: parentId }))
        const dropsTurn = isEdit ? Option.getOrUndefined(TurnBodies.droppedTurn(state, parentId)) : undefined

        return Option.match(anchor, {
          onNone: () => SessionStart.cases.Fresh.make({}),
          onSome: (resumeAt) => SessionStart.cases.ResumeAt.make({ anchor: resumeAt, ...(dropsTurn === undefined ? {} : { dropsTurn }) })
        })
      })

      const openSession = Effect.fnUntraced(function*(runtime: ThreadRuntime, state: ThreadState.ThreadState, parentId: Ids.MessageId | null) {
        const start = yield* sessionStart(runtime, state, parentId)

        return yield* sessions.session({
          threadId: runtime.threadId,
          start,
          newSessionOptions,
          environment: runtime.environment,
          requests: requestsFor(runtime)
        })
      })

      const planTurn = Effect.fnUntraced(function*(
        runtime: ThreadRuntime,
        opening: {
          readonly state: ThreadState.ThreadState
          readonly answers: Array.NonEmptyReadonlyArray<Answer>
          readonly parentId: Ids.MessageId | null
          readonly sendsPrompt: boolean
        }
      ) {
        const turnId = yield* newTurnId
        const at = yield* DateTime.now
        const session = yield* openSession(runtime, opening.state, opening.parentId)
        const plan: TurnPlan = {
          turnId,
          answers: opening.answers,
          session,
          prompt: opening.sendsPrompt ? Option.some(TurnBodies.promptOf(opening.answers)) : Option.none(),
          stopDeadline: yield* Deferred.make<void>()
        }
        const branch = opening.parentId !== null && opening.parentId !== opening.state.conversation.activeLeaf
          ? [Conversation.BranchSelected.make({ leafId: opening.parentId, cause: "turn" })]
          : []
        const bodies = [
          ...branch,
          ...TurnBodies.answersChained(opening.answers, { parentId: opening.parentId, turnId, at }),
          Run.TurnStarted.make({ turnId, answers: Array.map(opening.answers, (answer) => answer.id) })
        ]

        yield* Ref.set(runtime.live, Option.some({ plan, stop: Option.none() }))

        return { plan, bodies }
      })

      const launch = (runtime: ThreadRuntime, plan: TurnPlan) =>
        FiberMap.run(runs, runtime.threadId, runTurns(runtime, plan)).pipe(Effect.asVoid)

      const keepSteers = Effect.fnUntraced(function*(runtime: ThreadRuntime, keeps: (id: typeof Ids.ClientMessageId.Type) => boolean) {
        const drafts = yield* Ref.get(runtime.steers)
        const answered = Array.filter(Record.keys(drafts), (id) => !keeps(id))

        yield* Ref.set(runtime.steers, Record.filter(drafts, (_, id) => keeps(id)))
        yield* Effect.orDie(pendingSteers.settle(runtime.threadId, answered))
      })

      const translateFrame = (runtime: ThreadRuntime, progress: Ref.Ref<TurnProgress>, raw: unknown) =>
        runtime.exclusive.withPermit(Effect.gen(function*() {
          const at = yield* DateTime.now
          const current = yield* Ref.get(progress)
          const drafts = yield* Ref.get(runtime.steers)
          const [frames, translated] = TurnTranslator.step({ ...current.frames, steers: drafts }, raw, at)

          yield* Ref.set(progress, { frames, ended: Option.orElse(current.ended, () => translated.ended) })
          yield* appendAs(runtime, TurnBodies.assistant, translated.bodies)
          yield* keepSteers(runtime, (id) => Record.has(frames.steers, id))
          yield* Effect.forEach(translated.signals, (body) =>
            log.signal(ThreadEvent.ThreadSignal.make({ threadId: runtime.threadId, at, turnId: frames.turnId, body })), { discard: true })
        }))

      const costOf = Effect.fnUntraced(function*(runtime: ThreadRuntime, ended: Option.Option<TurnEnd>) {
        const total = Option.flatMap(ended, (end) => end.totalCostUsd)

        if (Option.isNone(total)) return Option.none<Cost.Cost>()

        const before = yield* Ref.getAndSet(runtime.sessionCost, total.value)

        return Option.some(usdCost(total.value >= before ? total.value - before : total.value))
      })

      const settleUnsurvivingSteers = Effect.fnUntraced(function*(runtime: ThreadRuntime, live: LiveTurn, progress: TurnProgress) {
        const drafts = yield* Ref.get(runtime.steers)
        const survivors = Option.match(live.stop, {
          onNone: () => Record.keys(drafts),
          onSome: (stop) => Array.filter(Record.keys(drafts), (id) => Array.contains(stop.survivors, id))
        })
        const settled = Array.filter(Record.toEntries(drafts), ([id]) => !Array.contains(survivors, id))
        const at = yield* DateTime.now

        return {
          bodies: TurnBodies.answersChained(
            Array.map(settled, ([id, draft]) => ({ id, parts: draft.parts, caller: draft.caller })),
            { parentId: progress.frames.chainEnd, turnId: live.plan.turnId, at }
          ),
          settledIds: Array.map(settled, ([id]) => id),
          survives: (id: typeof Ids.ClientMessageId.Type) => Array.contains(survivors, id)
        }
      })

      const withdrawTurnRequests = Effect.fnUntraced(function*(runtime: ThreadRuntime, live: LiveTurn) {
        const state = yield* snapshot(runtime.threadId)
        const open = TurnBodies.openRequestsOf(state, live.plan.turnId)
        const reason = Option.isSome(live.stop) ? "interrupted" : "turn-ended"
        const waiting = yield* Ref.get(runtime.waiting)

        yield* Effect.forEach(open, (requestId) =>
          Option.match(HashMap.get(waiting, requestId), {
            onNone: () => Effect.void,
            onSome: (answer) => Effect.asVoid(Deferred.succeed(answer, withdrawnResponse))
          }), { discard: true })
        yield* Ref.update(runtime.waiting, HashMap.removeMany(open))

        return Array.map(open, (requestId) => Requests.RequestWithdrawn.make({ requestId, reason }))
      })

      const anchorTurn = Effect.fnUntraced(function*(runtime: ThreadRuntime, live: LiveTurn, messageIds: ReadonlyArray<Ids.MessageId>) {
        const anchor = yield* live.plan.session.anchor

        yield* Option.match(anchor, {
          onNone: () => Effect.void,
          onSome: (kept) => Effect.orDie(anchors.record({ threadId: runtime.threadId, messageIds, anchor: kept }))
        })
      })

      const nextFromSteers = Effect.fnUntraced(function*(runtime: ThreadRuntime, state: ThreadState.ThreadState) {
        const drafts = yield* Ref.get(runtime.steers)
        const answers = Array.map(Record.toEntries(drafts), ([id, draft]) => ({ id, parts: draft.parts, caller: draft.caller }))

        if (!Array.isArrayNonEmpty(answers)) return Option.none()

        const held = yield* Ref.get(runtime.heldBySession)
        const sessionHoldsThem = Array.every(answers, (answer) => Array.contains(held, answer.id))
        const { plan, bodies } = yield* planTurn(runtime, {
          state,
          answers,
          parentId: state.conversation.activeLeaf,
          sendsPrompt: !sessionHoldsThem
        })

        yield* Ref.set(runtime.heldBySession, [])

        yield* appendAs(runtime, Array.headNonEmpty(answers).caller, bodies)
        yield* keepSteers(runtime, () => false)

        return Option.some(plan)
      })

      const nextFromQueue = Effect.fnUntraced(function*(runtime: ThreadRuntime, state: ThreadState.ThreadState) {
        const head = Array.head(state.run.queue)

        if (state.run.queueHeld || Option.isNone(head)) return Option.none()

        const answer = TurnBodies.answerOfQueueItem(head.value)
        const { plan, bodies } = yield* planTurn(runtime, { state, answers: [answer], parentId: state.conversation.activeLeaf, sendsPrompt: true })

        yield* appendAs(runtime, answer.caller, [queueChanged(Array.drop(state.run.queue, 1), false), ...bodies])

        return Option.some(plan)
      })

      const nextTurn = Effect.fnUntraced(function*(runtime: ThreadRuntime) {
        const state = yield* snapshot(runtime.threadId)
        const fromSteers = yield* nextFromSteers(runtime, state)

        if (Option.isSome(fromSteers)) return fromSteers

        const fromQueue = yield* nextFromQueue(runtime, state)

        if (Option.isNone(fromQueue)) yield* Ref.set(runtime.live, Option.none())

        return fromQueue
      })

      const cutOffWithoutResult = Effect.fnUntraced(function*(runtime: ThreadRuntime, progress: TurnProgress) {
        if (Option.isSome(progress.ended)) return []

        yield* sessions.close(runtime.threadId)

        return TurnTranslator.abandoned(progress.frames, yield* DateTime.now)
      })

      const finishTurn = (runtime: ThreadRuntime, progress: TurnProgress, failure: Option.Option<string>) =>
        runtime.exclusive.withPermit(Effect.gen(function*() {
          const live = yield* Effect.flatMap(Ref.get(runtime.live), Effect.fromOption)
          const cutOff = yield* cutOffWithoutResult(runtime, progress)
          const steers = yield* settleUnsurvivingSteers(runtime, live, progress)
          const withdrawn = yield* withdrawTurnRequests(runtime, live)
          const cost = yield* costOf(runtime, progress.ended)
          const usage = Option.flatMap(progress.ended, (end) => end.usage)
          const ended = Run.TurnEnded.make({
            turnId: live.plan.turnId,
            outcome: outcomeOf(live, progress, failure),
            ...Option.match(usage, { onNone: () => ({}), onSome: (turnUsage) => ({ usage: turnUsage }) }),
            ...Option.match(cost, { onNone: () => ({}), onSome: (turnCost) => ({ cost: turnCost }) })
          })

          yield* anchorTurn(runtime, live, [
            ...Array.map(live.plan.answers, (answer) => answer.id),
            ...progress.frames.settled,
            ...steers.settledIds
          ])
          yield* appendAs(runtime, TurnBodies.assistant, [...cutOff, ...steers.bodies, ...withdrawn, ended])
          yield* keepSteers(runtime, steers.survives)
          yield* Effect.orDie(log.compact(runtime.threadId))

          return yield* nextTurn(runtime)
        }).pipe(Effect.orDie))

      const runTurns = (runtime: ThreadRuntime, first: TurnPlan): Effect.Effect<void> =>
        Effect.gen(function*() {
          const progress = yield* Ref.make<TurnProgress>({
            frames: TurnTranslator.start({
              turnId: first.turnId,
              chainEnd: Array.lastNonEmpty(first.answers).id,
              steers: {}
            }),
            ended: Option.none()
          })
          const frames = Option.match(first.prompt, {
            onNone: () => first.session.queuedTurn,
            onSome: (prompt) => first.session.turn(prompt)
          })
          const exit = yield* frames.pipe(
            Stream.interruptWhen(Deferred.await(first.stopDeadline)),
            Stream.runForEach((raw) => translateFrame(runtime, progress, raw)),
            Effect.exit
          )
          const failure = Exit.match(exit, { onSuccess: () => Option.none<string>(), onFailure: (cause) => Option.some(`The Claude Agent SDK failed: ${Cause.pretty(cause)}`) })
          const next = yield* finishTurn(runtime, yield* Ref.get(progress), failure)

          yield* Option.match(next, { onNone: () => Effect.void, onSome: (plan) => runTurns(runtime, plan) })
        })

      const once = <A, E>(
        command: { readonly threadId: ThreadId.ThreadId; readonly commandId: Ids.CommandId },
        replay: (reply: Schema.Json) => Effect.Effect<A>,
        work: (runtime: ThreadRuntime) => Effect.Effect<A, E>
      ) =>
        exclusively(command.threadId, (runtime) =>
          Effect.flatMap(repliedBefore(command), Option.match({ onSome: replay, onNone: () => work(runtime) })))

      const replayAccepted = (reply: Schema.Json) => Effect.orDie(decodeAccepted(reply))

      const createThread = Effect.fn("ThreadWriter.createThread")(function*(command: {
        readonly commandId: Ids.CommandId
        readonly threadId: ThreadId.ThreadId
        readonly settings?: ThreadMeta.ThreadSettings
        readonly caller: Caller
      }) {
        yield* once(command, () => Effect.void, Effect.fnUntraced(function*(runtime) {
          const state = yield* snapshot(command.threadId)

          if (state.meta.created) return yield* new ProtocolError.ThreadExists({ threadId: command.threadId })

          yield* commitAs(runtime, command, [
            ThreadMeta.ThreadCreated.make({ forkedFrom: null, compareGroup: null, settings: command.settings ?? defaultSettings })
          ], null)
        }))
      })

      const startNow = Effect.fnUntraced(function*(
        runtime: ThreadRuntime,
        opening: {
          readonly command: { readonly commandId: Ids.CommandId; readonly caller: Caller }
          readonly state: ThreadState.ThreadState
          readonly answer: Answer
          readonly parentId: Ids.MessageId | null
          readonly before: ThreadEventBodies
          readonly accepted: (turnId: Ids.TurnId) => Rpcs.TurnAccepted
        }
      ) {
        const { plan, bodies } = yield* planTurn(runtime, {
          state: opening.state,
          answers: [opening.answer],
          parentId: opening.parentId,
          sendsPrompt: true
        })
        const accepted = opening.accepted(plan.turnId)

        yield* commitAs(runtime, opening.command, [...opening.before, ...bodies], encodeAccepted(accepted))
        yield* launch(runtime, plan)

        return accepted
      })

      const steerLive = Effect.fnUntraced(function*(
        runtime: ThreadRuntime,
        steering: {
          readonly command: { readonly commandId: Ids.CommandId; readonly caller: Caller }
          readonly live: LiveTurn
          readonly answer: Answer
          readonly before: ThreadEventBodies
        }
      ) {
        const turnId = steering.live.plan.turnId
        const accepted = { messageId: steering.answer.id, disposition: Steered.make({ turnId }) }

        yield* Effect.orDie(pendingSteers.accept({ threadId: runtime.threadId, ...steering.answer }))
        yield* Ref.update(runtime.steers, Record.set(steering.answer.id, {
          parts: steering.answer.parts,
          author: TurnTranslator.authorOf(steering.answer.caller.initiator),
          caller: steering.answer.caller
        }))
        yield* steering.live.plan.session.steer({ message: steering.answer.id, parts: steering.answer.parts }).pipe(
          Effect.andThen(Ref.update(runtime.heldBySession, Array.append(steering.answer.id))),
          Effect.catch((error) => Effect.logWarning("The SDK did not take a steer; it will answer the next turn", error))
        )
        yield* commitAs(runtime, steering.command, [...steering.before, Run.TurnSteered.make({ turnId, messageId: steering.answer.id })], encodeAccepted(accepted))

        return accepted
      })

      const queueItemOf = Effect.fnUntraced(function*(command: Rpcs.SendTurn & { readonly caller: Caller }) {
        const item: Run.QueueItem = {
          id: command.messageId,
          parts: command.parts,
          settings: command.settings,
          enqueuedAt: yield* DateTime.now,
          device: command.caller.device,
          initiator: command.caller.initiator
        }

        return item
      })

      const enqueue = Effect.fnUntraced(function*(runtime: ThreadRuntime, command: Rpcs.SendTurn & { readonly caller: Caller }, state: ThreadState.ThreadState) {
        const item = yield* queueItemOf(command)
        const accepted = { messageId: command.messageId, disposition: Queued.make({ position: state.run.queue.length }) }

        yield* commitAs(runtime, command, [queueChanged([...state.run.queue, item], state.run.queueHeld)], encodeAccepted(accepted))

        return accepted
      })

      const releaseHeldQueue = Effect.fnUntraced(function*(runtime: ThreadRuntime, command: Rpcs.SendTurn & { readonly caller: Caller }, state: ThreadState.ThreadState) {
        const item = yield* queueItemOf(command)
        const [head, ...rest] = [...state.run.queue, item] as const
        const position = rest.length - 1

        return yield* startNow(runtime, {
          command,
          state,
          answer: TurnBodies.answerOfQueueItem(head),
          parentId: state.conversation.activeLeaf,
          before: [queueChanged(rest, false)],
          accepted: (turnId) =>
            head.id === item.id
              ? { messageId: item.id, disposition: Started.make({ turnId }) }
              : { messageId: item.id, disposition: Queued.make({ position }) }
        })
      })

      const sendNow = Effect.fnUntraced(function*(runtime: ThreadRuntime, command: Rpcs.SendTurn & { readonly caller: Caller }, state: ThreadState.ThreadState) {
        const live = yield* Ref.get(runtime.live)
        const answer = { id: command.messageId, parts: command.parts, caller: command.caller }
        const parentId = command.parentId ?? state.conversation.activeLeaf
        const editing = parentId !== state.conversation.activeLeaf
        const startsAtOnce = command.mode === "steer" || !state.run.queueHeld

        if (editing && Option.isSome(live)) return yield* new ProtocolError.SendRejected({ reason: "turn-in-progress" })
        if (parentId !== null && !Conversation.isVisible(state.conversation, parentId)) return yield* new ProtocolError.SendRejected({ reason: "parent-not-found" })
        if (Option.isSome(live) && command.mode === "steer") return yield* steerLive(runtime, { command, live: live.value, answer, before: [] })
        if (Option.isSome(live)) return yield* enqueue(runtime, command, state)
        if (startsAtOnce) return yield* startNow(runtime, { command, state, answer, parentId, before: [], accepted: startedAs(answer) })

        return yield* releaseHeldQueue(runtime, command, state)
      })

      const send = Effect.fn("ThreadWriter.send")(function*(command: Rpcs.SendTurn & { readonly caller: Caller }) {
        return yield* once(command, replayAccepted, Effect.fnUntraced(function*(runtime) {
          const state = yield* createdThread(command.threadId)

          return yield* sendNow(runtime, command, state)
        }))
      })

      const stopQueue = (state: ThreadState.ThreadState, queue: Stop["queue"]) => {
        if (queue === "clear") return queueChanged([], false)

        return queueChanged(state.run.queue, queue === "hold")
      }

      const stop = Effect.fn("ThreadWriter.stop")(function*(command: Stop) {
        yield* once(command, () => Effect.void, Effect.fnUntraced(function*(runtime) {
          const state = yield* createdThread(command.threadId)
          const live = yield* Ref.get(runtime.live)

          if (Option.isNone(live)) return

          const survivors = yield* live.value.plan.session.interrupt.pipe(
            Effect.catch((error) => Effect.as(Effect.logWarning("The SDK did not take the interrupt", error), []))
          )

          yield* Ref.set(runtime.live, Option.some({ ...live.value, stop: Option.some({ survivors }) }))
          yield* Ref.update(runtime.heldBySession, Array.filter((id) => Array.contains(survivors, id)))
          yield* commitAs(runtime, command, [stopQueue(state, command.queue)], null)
          yield* Effect.forkIn(
            Effect.andThen(Effect.sleep(stopGrace), Deferred.succeed(live.value.plan.stopDeadline, undefined)),
            runtime.scope
          )
        }))
      })

      const resumeQueue = Effect.fn("ThreadWriter.resumeQueue")(function*(command: { readonly commandId: Ids.CommandId; readonly threadId: ThreadId.ThreadId; readonly caller: Caller }) {
        yield* once(command, () => Effect.void, Effect.fnUntraced(function*(runtime) {
          const state = yield* createdThread(command.threadId)
          const live = yield* Ref.get(runtime.live)
          const head = Array.head(state.run.queue)

          if (!state.run.queueHeld) return
          if (Option.isSome(live) || Option.isNone(head)) return yield* commitAs(runtime, command, [queueChanged(state.run.queue, false)], null)

          const answer = TurnBodies.answerOfQueueItem(head.value)

          yield* startNow(runtime, {
            command,
            state,
            answer,
            parentId: state.conversation.activeLeaf,
            before: [queueChanged(Array.drop(state.run.queue, 1), false)],
            accepted: startedAs(answer)
          })
        }))
      })

      const missingQueueItem = (state: ThreadState.ThreadState, edit: Rpcs.QueueEdit) =>
        Conversation.knows(state.conversation, edit.id) ? new ProtocolError.QueueItemStarted({ id: edit.id }) : new ProtocolError.QueueItemNotFound({ id: edit.id })

      const editQueue = Effect.fn("ThreadWriter.editQueue")(function*(command: {
        readonly commandId: Ids.CommandId
        readonly threadId: ThreadId.ThreadId
        readonly edit: Rpcs.QueueEdit
        readonly caller: Caller
      }) {
        yield* once(command, () => Effect.void, Effect.fnUntraced(function*(runtime) {
          const state = yield* createdThread(command.threadId)
          const edited = yield* Effect.fromOption(QueueEdits.apply(state.run.queue, command.edit)).pipe(
            Effect.mapError(() => missingQueueItem(state, command.edit))
          )
          const before = [queueChanged(edited.queue, state.run.queueHeld)]

          if (Option.isNone(edited.sendNow)) return yield* commitAs(runtime, command, before, null)

          const answer = TurnBodies.answerOfQueueItem(edited.sendNow.value)
          const live = yield* Ref.get(runtime.live)

          yield* Option.match(live, {
            onNone: () => startNow(runtime, { command, state, answer, parentId: state.conversation.activeLeaf, before, accepted: startedAs(answer) }),
            onSome: (running) => steerLive(runtime, { command, live: running, answer, before })
          })
        }))
      })

      const grantFor = Effect.fnUntraced(function*(command: {
        readonly threadId: ThreadId.ThreadId
        readonly response: Requests.RequestResponse
        readonly by: Actor.Actor
      }, body: PermissionBody) {
        const scope = Option.flatMap(ChatRequests.rememberedChoice(command.response), (remember) =>
          ChatRequests.grantScopeOf(remember, command.threadId))

        if (Option.isNone(scope)) return

        const grantedAt = yield* DateTime.now
        const grantId = yield* Effect.map(random.uuidV4(), (uuid) => Ids.GrantId.make(`grant_${uuid}`))

        yield* Effect.orDie(grants.grant({
          grantId,
          tool: body.tool,
          toolDefinitionHash: body.toolDefinitionHash,
          scope: scope.value,
          label: body.title,
          grantedAt,
          grantedBy: command.by,
          expiresAt: null
        }))
      })

      const respond = Effect.fn("ThreadWriter.respond")(function*(command: {
        readonly commandId: Ids.CommandId
        readonly threadId: ThreadId.ThreadId
        readonly requestId: Ids.RequestId
        readonly response: Requests.RequestResponse
        readonly by: Actor.Actor
      }) {
        yield* once(command, () => Effect.void, Effect.fnUntraced(function*(runtime) {
          const state = yield* createdThread(command.threadId)
          const entry = yield* Effect.fromNullishOr(state.requests.entries[command.requestId]).pipe(
            Effect.mapError(() => new ProtocolError.RequestMismatch({ requestId: command.requestId, expected: "a request on this thread" }))
          )

          if (!TurnBodies.isOpenRequest(state, command.requestId)) return yield* new ProtocolError.RequestClosed({ requestId: command.requestId, status: entry.status })
          if (!Array.contains(entry.request.channels, command.by.channel)) return yield* new ProtocolError.NotAllowedToRespond({ requestId: command.requestId, reason: "channel" })
          if (!ChatRequests.fits(entry.request.body, command.response)) return yield* new ProtocolError.RequestMismatch({ requestId: command.requestId, expected: ChatRequests.expectedFor(entry.request.body) })

          if (ChatRequests.isPermission(entry.request.body)) yield* grantFor(command, entry.request.body)

          yield* commitAs(runtime, { commandId: command.commandId, caller: command.by }, [
            Requests.RequestResolved.make({ requestId: command.requestId, resolution: Responded.make({ response: command.response, by: command.by }) })
          ], null)

          const waiting = yield* Ref.get(runtime.waiting)

          yield* Option.match(HashMap.get(waiting, command.requestId), {
            onNone: () => Effect.void,
            onSome: (answer) => Deferred.succeed(answer, command.response)
          })
          yield* Ref.update(runtime.waiting, HashMap.remove(command.requestId))
        }))
      })

      const closeGhost = Effect.fn("ThreadWriter.closeGhost")(function*(threadId: ThreadId.GhostThreadId) {
        const runtime = yield* SynchronizedRef.modify(runtimes, (known) => [HashMap.get(known, threadId), HashMap.remove(known, threadId)] as const)

        yield* FiberMap.remove(runs, threadId)
        yield* sessions.close(threadId)
        yield* Effect.orDie(log.forget(threadId))
        yield* Effect.orDie(anchors.forget(threadId))
        yield* Effect.orDie(pendingSteers.forget(threadId))
        yield* Option.match(runtime, {
          onNone: () => Effect.void,
          onSome: (closing) => Scope.close(closing.scope, Exit.void)
        })
      })

      const recoverThread = (threadId: ThreadId.ThreadId) =>
        exclusively(threadId, Effect.fnUntraced(function*(runtime) {
          const state = yield* snapshot(threadId)
          const steers = yield* acceptedSteers(threadId)
          const leftOpen = ThreadRecovery.leftOpen(state)

          yield* Ref.set(runtime.steers, steers)
          yield* Ref.set(runtime.heldBySession, [])

          yield* keepSteers(runtime, (id) => !Conversation.knows(state.conversation, id))

          if (!ThreadRecovery.needsWork({ state, pendingSteers: Record.size(steers) })) return

          yield* Effect.logInfo("Recovering a thread after a restart", {
            "thread.id": threadId,
            "recovery.turn_interrupted": state.run.openTurn !== null,
            "recovery.requests_withdrawn": leftOpen.requests,
            "recovery.steers_reoffered": Record.size(steers),
            "recovery.queued": state.run.queue.length
          })
          yield* appendAs(runtime, TurnBodies.server, leftOpen.bodies)

          const next = yield* nextTurn(runtime)

          yield* Option.match(next, { onNone: () => Effect.void, onSome: (plan) => launch(runtime, plan) })
        }))

      const recover = Effect.fn("ThreadWriter.recover")(function*() {
        const threads = yield* Effect.orDie(log.durableThreads)

        yield* Effect.forEach(threads, recoverThread, { discard: true })
      })

      return ThreadWriter.of({ createThread, send, stop, resumeQueue, editQueue, respond, closeGhost, recover: recover() })
    })
  )
}
