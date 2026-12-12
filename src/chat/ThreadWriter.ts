import {
  Actor,
  Apps,
  Conversation,
  Cost,
  Ids,
  MessagePart,
  ProtocolError,
  Requests,
  Rpcs,
  Run,
  ThreadEvent,
  ThreadId,
  ThreadList,
  ThreadMeta,
  ThreadState
} from "@chat-primitives/core/protocol"
import {
  Array,
  Cause,
  Context,
  Data,
  DateTime,
  Deferred,
  Effect,
  Exit,
  FiberMap,
  HashMap,
  Layer,
  Option,
  Record,
  Redacted,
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
import { RouterClient } from "../mcp/RouterClient.ts"
import { GhostHomes } from "../session/GhostHomes.ts"
import { ElicitationDecision, type ElicitationRequest, PermissionDecision, type PermissionRequest } from "../session/SessionRequests.ts"
import { SessionStart } from "../session/SessionStart.ts"
import { type SessionPrompt, ThreadSessions } from "../session/ThreadSessions.ts"
import { MessageAnchors } from "../thread/MessageAnchors.ts"
import { ThreadEventLog } from "../thread/ThreadEventLog.ts"
import { type CurrentDefinition, ToolDefinitions } from "../tools/ToolDefinitions.ts"
import { ToolGrants } from "../tools/ToolGrants.ts"
import { ToolIdentities } from "../tools/ToolIdentities.ts"
import { AppParts, type DeliveredContext } from "./AppParts.ts"
import { ChatElicitations, Elicitation } from "./ChatElicitations.ts"
import { ChatRequests, type PermissionBody } from "./ChatRequests.ts"
import { PendingSteers } from "./PendingSteers.ts"
import { QueueEdits } from "./QueueEdits.ts"
import { ThreadActions } from "./ThreadActions.ts"
import { ThreadForks } from "./ThreadForks.ts"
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
  readonly ended: Deferred.Deferred<void>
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
  readonly waiting: Ref.Ref<HashMap.HashMap<Ids.RequestId, Deferred.Deferred<WaitingAnswer>>>
  readonly deliveredContext: Ref.Ref<DeliveredContext>
  readonly sessionCost: Ref.Ref<number>
  readonly environment: Record<string, string>
  readonly scope: Scope.Closeable
}

type WaitingAnswer = Data.TaggedEnum<{
  Responded: { readonly response: Requests.RequestResponse }
  SecretGiven: { readonly value: Redacted.Redacted<string> }
}>

const WaitingAnswer = Data.taggedEnum<WaitingAnswer>()

type TurnProgress = { readonly frames: TurnFrames; readonly ended: Option.Option<TurnEnd> }

type Command = { readonly commandId: Ids.CommandId; readonly threadId: ThreadId.ThreadId; readonly caller: Caller }

type Stop = Command & { readonly queue: "hold" | "clear" | "continue" }

type Regenerate = Command & { readonly messageId: Ids.MessageId }

type SelectBranch = Command & { readonly leafId: Ids.MessageId }

type Fork = Command & {
  readonly atMessageId: Ids.MessageId
  readonly newThreadId: ThreadId.PersistentThreadId
  readonly quote?: typeof MessagePart.QuoteRange.Type
}

type ThreadAction = Command & { readonly action: ThreadList.ThreadAction }

type Respond = {
  readonly commandId: Ids.CommandId
  readonly threadId: ThreadId.ThreadId
  readonly requestId: Ids.RequestId
  readonly by: Actor.Actor
}

type ProvideSecret = Respond & { readonly value: Redacted.Redacted<string> }

type McpAppCall = Command & { readonly toolCallId: Ids.ToolCallId; readonly call: typeof Apps.McpAppCall.Type }

type McpAppResult = typeof Apps.McpAppResult.Type

type McpAppPart = typeof MessagePart.McpAppPart.Type

type RespondErrors = ProtocolError.ThreadNotFound | ProtocolError.RequestClosed | ProtocolError.RequestMismatch | ProtocolError.NotAllowedToRespond

const [Started, Queued, Steered] = Rpcs.TurnDisposition.members

const [, InterruptedOutcome, FailedOutcome] = Run.TurnOutcome.members

const stopGrace = "15 seconds"

const [Responded, SecretProvided, Completed] = Requests.Resolution.members

const [, DenyResponse] = Requests.RequestResponse.members

const [ToolResult, AppAccepted] = Apps.McpAppResult.members

const [, , AppInitiator] = Actor.Initiator.members

const encodeAccepted = Schema.encodeSync(Rpcs.TurnAccepted)

const decodeAccepted = Schema.decodeUnknownEffect(Rpcs.TurnAccepted)

const encodeActionResult = Schema.encodeSync(ThreadList.ThreadActionResult)

const decodeActionResult = Schema.decodeUnknownEffect(ThreadList.ThreadActionResult)

const AppResultJson = Schema.toCodecJson(Apps.McpAppResult)

const encodeAppResult = Schema.encodeSync(AppResultJson)

const decodeAppResult = Schema.decodeUnknownEffect(AppResultJson)

const decodeForkReply = Schema.decodeUnknownEffect(ThreadId.PersistentThreadId)

const withdrawnResponse = DenyResponse.make({ message: "The request was withdrawn.", interrupt: false })

const withdrawn = WaitingAnswer.Responded({ response: withdrawnResponse })

const responseOf = WaitingAnswer.$match({
  Responded: ({ response }) => response,
  SecretGiven: () => withdrawnResponse
})

const secretDecision = (key: string) =>
  WaitingAnswer.$match({
    SecretGiven: ({ value }) => ElicitationDecision.cases.Accept.make({ content: { [key]: Redacted.value(value) } }),
    Responded: ({ response }) => ChatElicitations.formDecision(response)
  })

const noTurnDecision = PermissionDecision.cases.Deny.make({ message: "No turn is running.", interrupt: false })

const appRefused = (reason: ProtocolError.McpAppRefused["reason"], detail?: string) =>
  new ProtocolError.McpAppRefused({ reason, ...(detail === undefined ? {} : { detail }) })

const appCaller = (app: McpAppPart, caller: Caller): Caller => ({
  device: caller.device,
  initiator: AppInitiator.make({ toolCallId: app.toolCallId, serverName: app.serverName })
})

const routedToolOf = (app: McpAppPart, name: string): MessagePart.ToolIdentity =>
  ToolIdentities.of("mcp__router__call_tool", { tool: `${app.serverName}/${name}` })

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
  respond(command: Respond & { readonly response: Requests.RequestResponse }): Effect.Effect<void, RespondErrors>
  provideSecret(command: ProvideSecret): Effect.Effect<void, RespondErrors>
  regenerate(command: Regenerate): Effect.Effect<Rpcs.TurnAccepted, ProtocolError.ThreadNotFound | ProtocolError.MessageNotFound | ProtocolError.TurnInProgress>
  selectBranch(command: SelectBranch): Effect.Effect<void, ProtocolError.ThreadNotFound | ProtocolError.MessageNotFound | ProtocolError.TurnInProgress>
  fork(command: Fork): Effect.Effect<
    ThreadId.PersistentThreadId,
    ProtocolError.ThreadNotFound | ProtocolError.ThreadIsGhost | ProtocolError.MessageNotFound | ProtocolError.ThreadExists
  >
  threadAction(command: ThreadAction): Effect.Effect<typeof ThreadList.ThreadActionResult.Type, ProtocolError.ThreadNotFound | ProtocolError.ThreadIsGhost>
  mcpAppCall(command: McpAppCall): Effect.Effect<McpAppResult, ProtocolError.ThreadNotFound | ProtocolError.McpAppRefused>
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
      const router = yield* RouterClient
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
          waiting: yield* Ref.make(HashMap.empty<Ids.RequestId, Deferred.Deferred<WaitingAnswer>>()),
          deliveredContext: yield* Ref.make<DeliveredContext>({}),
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

        if (!state.meta.created || state.meta.deleted) return yield* new ProtocolError.ThreadNotFound({ threadId })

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

      const openRequest = (runtime: ThreadRuntime, opened: Requests.Request) =>
        runtime.exclusive.withPermit(appendAs(runtime, TurnBodies.assistant, [Requests.RequestOpened.make({ request: opened })]))

      const awaitAnswer = Effect.fnUntraced(function*(runtime: ThreadRuntime, opened: Requests.Request) {
        const answer = yield* Deferred.make<WaitingAnswer>()

        yield* runtime.exclusive.withPermit(Effect.andThen(
          Ref.update(runtime.waiting, HashMap.set(opened.id, answer)),
          appendAs(runtime, TurnBodies.assistant, [Requests.RequestOpened.make({ request: opened })])
        ))

        return yield* Deferred.await(answer).pipe(Effect.onInterrupt(() => withdrawIfOpen(runtime, opened.id)))
      })

      const whileRunning = <A>(runtime: ThreadRuntime, idle: A, ask: (turnId: Ids.TurnId) => Effect.Effect<A>) =>
        Effect.flatMap(liveTurnId(runtime), Option.match({ onNone: () => Effect.succeed(idle), onSome: ask }))

      const askPerson = Effect.fnUntraced(function*(
        runtime: ThreadRuntime,
        asking: { readonly request: PermissionRequest; readonly turnId: Ids.TurnId; readonly tool: MessagePart.ToolIdentity; readonly current: CurrentDefinition }
      ) {
        const { request, turnId, tool, current } = asking
        const at = yield* DateTime.now
        const definitionChanged = yield* definitionChange(runtime.threadId, tool, current)
        const answer = yield* awaitAnswer(runtime, ChatRequests.permission({ request, turnId, tool, toolDefinitionHash: current.hash, definitionChanged, at }))

        return ChatRequests.decisionOf(responseOf(answer))
      })

      const askPlan = Effect.fnUntraced(function*(runtime: ThreadRuntime, request: PermissionRequest, turnId: Ids.TurnId) {
        const answer = yield* awaitAnswer(runtime, ChatRequests.plan({ request, turnId, at: yield* DateTime.now }))

        return ChatRequests.planDecisionOf(request, responseOf(answer))
      })

      const toolPermission = Effect.fnUntraced(function*(runtime: ThreadRuntime, request: PermissionRequest) {
        const tool = ToolIdentities.of(request.toolName, request.input)
        const current = yield* definitions.current(tool)
        const granted = yield* Effect.orDie(grants.matching({ tool, toolDefinitionHash: current.hash, threadId: runtime.threadId }))

        if (Option.isSome(granted)) return PermissionDecision.cases.Allow.make({})

        return yield* whileRunning(runtime, noTurnDecision, (turnId) => askPerson(runtime, { request, turnId, tool, current }))
      })

      const permissionFor = (runtime: ThreadRuntime) => (request: PermissionRequest) =>
        ChatRequests.isPlan(request)
          ? whileRunning(runtime, noTurnDecision, (turnId) => askPlan(runtime, request, turnId))
          : toolPermission(runtime, request)

      const askElicitation = Effect.fnUntraced(function*(runtime: ThreadRuntime, request: ElicitationRequest, turnId: Ids.TurnId) {
        const elicitation = ChatElicitations.of(request)
        const opened = ChatElicitations.request({
          id: ChatElicitations.idOf(request, yield* random.uuidV4()),
          elicitation,
          turnId,
          at: yield* DateTime.now
        })

        return yield* Elicitation.match(elicitation, {
          SignIn: () => Effect.as(openRequest(runtime, opened), ElicitationDecision.cases.Accept.make({ content: {} })),
          Secret: ({ key }) => Effect.map(awaitAnswer(runtime, opened), secretDecision(key)),
          Form: () => Effect.map(awaitAnswer(runtime, opened), (answer) => ChatElicitations.formDecision(responseOf(answer)))
        })
      })

      const requestsFor = (runtime: ThreadRuntime) => ({
        permission: permissionFor(runtime),
        elicitation: (request: ElicitationRequest) =>
          whileRunning(runtime, ElicitationDecision.cases.Decline.make({}), (turnId) => askElicitation(runtime, request, turnId))
      })

      const sessionStart = Effect.fnUntraced(function*(
        runtime: ThreadRuntime,
        resuming: { readonly state: ThreadState.ThreadState; readonly parentId: Ids.MessageId | null; readonly leaf: Ids.MessageId | null }
      ) {
        const { state, parentId, leaf } = resuming
        const isEdit = parentId !== state.conversation.activeLeaf

        if (isEdit) yield* sessions.close(runtime.threadId)

        if (parentId === null) return SessionStart.cases.Fresh.make({})

        const anchor = yield* Effect.orDie(anchors.anchorOf({ threadId: runtime.threadId, messageId: parentId }))
        const dropsTurn = isEdit ? Option.getOrUndefined(TurnBodies.droppedTurn(state, { parentId, leaf })) : undefined

        return Option.match(anchor, {
          onNone: () => SessionStart.cases.Fresh.make({}),
          onSome: (resumeAt) => SessionStart.cases.Fork.make({ anchor: resumeAt, ...(dropsTurn === undefined ? {} : { dropsTurn }) })
        })
      })

      const openSession = Effect.fnUntraced(function*(runtime: ThreadRuntime, start: SessionStart) {
        return yield* sessions.session({
          threadId: runtime.threadId,
          start,
          newSessionOptions,
          environment: runtime.environment,
          requests: requestsFor(runtime)
        })
      })

      const withAppContext = Effect.fnUntraced(function*(runtime: ThreadRuntime, state: ThreadState.ThreadState, prompt: SessionPrompt) {
        const delivered = yield* Ref.get(runtime.deliveredContext)
        const appContext = AppParts.undelivered(state, delivered)

        if (!Array.isReadonlyArrayNonEmpty(appContext)) return prompt

        yield* Ref.set(runtime.deliveredContext, AppParts.deliveredWith(delivered, appContext))

        return { ...prompt, appContext }
      })

      const liveTurn = Effect.fnUntraced(function*(
        runtime: ThreadRuntime,
        opening: { readonly answers: Array.NonEmptyReadonlyArray<Answer>; readonly start: SessionStart; readonly prompt: Option.Option<SessionPrompt> }
      ) {
        const plan: TurnPlan = {
          turnId: yield* newTurnId,
          answers: opening.answers,
          session: yield* openSession(runtime, opening.start),
          prompt: opening.prompt,
          stopDeadline: yield* Deferred.make<void>(),
          ended: yield* Deferred.make<void>()
        }

        yield* Ref.set(runtime.live, Option.some({ plan, stop: Option.none() }))

        return plan
      })

      const branchTo = (state: ThreadState.ThreadState, leafId: Ids.MessageId | null) =>
        leafId !== null && leafId !== state.conversation.activeLeaf ? [Conversation.BranchSelected.make({ leafId, cause: "turn" })] : []

      const planTurn = Effect.fnUntraced(function*(
        runtime: ThreadRuntime,
        opening: {
          readonly state: ThreadState.ThreadState
          readonly answers: Array.NonEmptyReadonlyArray<Answer>
          readonly parentId: Ids.MessageId | null
          readonly sendsPrompt: boolean
        }
      ) {
        const { state, answers, parentId } = opening
        const start = yield* sessionStart(runtime, { state, parentId, leaf: state.conversation.activeLeaf })
        const prompt = opening.sendsPrompt ? Option.some(yield* withAppContext(runtime, state, TurnBodies.promptOf(answers))) : Option.none()
        const plan = yield* liveTurn(runtime, { answers, start, prompt })
        const bodies = [
          ...branchTo(state, parentId),
          ...TurnBodies.answersChained(answers, { parentId, turnId: plan.turnId, at: yield* DateTime.now }),
          Run.TurnStarted.make({ turnId: plan.turnId, answers: Array.map(answers, (answer) => answer.id) })
        ]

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

      const resolveSignIns = Effect.fnUntraced(function*(runtime: ThreadRuntime, elicitationIds: ReadonlyArray<string>) {
        if (!Array.isReadonlyArrayNonEmpty(elicitationIds)) return

        const state = yield* snapshot(runtime.threadId)
        const open = Array.filter(Array.map(elicitationIds, ChatElicitations.idOfCompletion), (requestId) => TurnBodies.isOpenRequest(state, requestId))

        yield* appendAs(runtime, TurnBodies.assistant, Array.map(open, (requestId) => Requests.RequestResolved.make({ requestId, resolution: Completed.make({}) })))
      })

      const warnSupersededOutsideTurn = (runtime: ThreadRuntime, messageIds: ReadonlyArray<Ids.MessageId>) =>
        Array.isReadonlyArrayNonEmpty(messageIds)
          ? Effect.logWarning("The SDK superseded messages from an earlier turn; they stay in the thread", {
            "thread.id": runtime.threadId,
            "superseded.message_ids": messageIds
          })
          : Effect.void

      const translateFrame = (runtime: ThreadRuntime, progress: Ref.Ref<TurnProgress>, raw: unknown) =>
        runtime.exclusive.withPermit(Effect.gen(function*() {
          const at = yield* DateTime.now
          const current = yield* Ref.get(progress)
          const drafts = yield* Ref.get(runtime.steers)
          const [frames, translated] = TurnTranslator.step({ ...current.frames, steers: drafts }, raw, at)

          yield* Ref.set(progress, { frames, ended: Option.orElse(current.ended, () => translated.ended) })
          yield* appendAs(runtime, TurnBodies.assistant, translated.bodies)
          yield* resolveSignIns(runtime, translated.completedElicitations)
          yield* warnSupersededOutsideTurn(runtime, translated.supersededOutsideTurn)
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
            onSome: (answer) => Effect.asVoid(Deferred.succeed(answer, withdrawn))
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
          yield* Deferred.succeed(live.plan.ended, undefined)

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
            ThreadMeta.ThreadCreated.make({ forkedFrom: null, compareGroup: null, settings: command.settings ?? ThreadForks.defaultSettings })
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
        const stopping = yield* once(command, () => Effect.succeed(Option.none<Deferred.Deferred<void>>()), Effect.fnUntraced(function*(runtime) {
          const state = yield* createdThread(command.threadId)
          const live = yield* Ref.get(runtime.live)

          if (Option.isNone(live)) {
            yield* commitAs(runtime, command, [stopQueue(state, command.queue)], null)

            return Option.none<Deferred.Deferred<void>>()
          }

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

          return Option.some(live.value.plan.ended)
        }))

        yield* Option.match(stopping, { onNone: () => Effect.void, onSome: Deferred.await })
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

      const openEntryFor = Effect.fnUntraced(function*(state: ThreadState.ThreadState, command: Respond) {
        const entry = yield* Effect.fromNullishOr(state.requests.entries[command.requestId]).pipe(
          Effect.mapError(() => new ProtocolError.RequestMismatch({ requestId: command.requestId, expected: "a request on this thread" }))
        )

        if (!TurnBodies.isOpenRequest(state, command.requestId)) return yield* new ProtocolError.RequestClosed({ requestId: command.requestId, status: entry.status })
        if (!Array.contains(entry.request.channels, command.by.channel)) return yield* new ProtocolError.NotAllowedToRespond({ requestId: command.requestId, reason: "channel" })

        return entry
      })

      const resolveWaiting = Effect.fnUntraced(function*(runtime: ThreadRuntime, requestId: Ids.RequestId, answer: WaitingAnswer) {
        const waiting = yield* Ref.get(runtime.waiting)

        yield* Option.match(HashMap.get(waiting, requestId), {
          onNone: () => Effect.void,
          onSome: (pending) => Deferred.succeed(pending, answer)
        })
        yield* Ref.update(runtime.waiting, HashMap.remove(requestId))
      })

      const respond = Effect.fn("ThreadWriter.respond")(function*(command: Respond & { readonly response: Requests.RequestResponse }) {
        yield* once(command, () => Effect.void, Effect.fnUntraced(function*(runtime) {
          const state = yield* createdThread(command.threadId)
          const entry = yield* openEntryFor(state, command)

          if (!ChatRequests.fits(entry.request.body, command.response)) return yield* new ProtocolError.RequestMismatch({ requestId: command.requestId, expected: ChatRequests.expectedFor(entry.request.body) })

          if (ChatRequests.isPermission(entry.request.body)) yield* grantFor(command, entry.request.body)

          yield* commitAs(runtime, { commandId: command.commandId, caller: command.by }, [
            Requests.RequestResolved.make({ requestId: command.requestId, resolution: Responded.make({ response: command.response, by: command.by }) })
          ], null)
          yield* resolveWaiting(runtime, command.requestId, WaitingAnswer.Responded({ response: command.response }))
        }))
      })

      const provideSecret = Effect.fn("ThreadWriter.provideSecret")(function*(command: ProvideSecret) {
        yield* once(command, () => Effect.void, Effect.fnUntraced(function*(runtime) {
          const state = yield* createdThread(command.threadId)
          const entry = yield* openEntryFor(state, command)

          if (!Requests.RequestBody.guards.Secret(entry.request.body)) return yield* new ProtocolError.RequestMismatch({ requestId: command.requestId, expected: ChatRequests.expectedFor(entry.request.body) })

          yield* commitAs(runtime, { commandId: command.commandId, caller: command.by }, [
            Requests.RequestResolved.make({ requestId: command.requestId, resolution: SecretProvided.make({ by: command.by }) })
          ], null)
          yield* resolveWaiting(runtime, command.requestId, WaitingAnswer.SecretGiven({ value: command.value }))
        }))
      })

      const regenerate = Effect.fn("ThreadWriter.regenerate")(function*(command: Regenerate) {
        return yield* once(command, replayAccepted, Effect.fnUntraced(function*(runtime) {
          const state = yield* createdThread(command.threadId)
          const live = yield* Ref.get(runtime.live)

          if (Option.isSome(live)) return yield* new ProtocolError.TurnInProgress({ turnId: live.value.plan.turnId })

          const { answer, parentId } = yield* Effect.fromOption(TurnBodies.regeneration(state, command.messageId, command.caller)).pipe(
            Effect.mapError(() => new ProtocolError.MessageNotFound({ messageId: command.messageId }))
          )
          const start = yield* sessionStart(runtime, { state, parentId, leaf: command.messageId })
          const promptId = Ids.ClientMessageId.make(yield* random.uuidV4())
          const prompt = yield* withAppContext(runtime, state, { message: promptId, parts: answer.parts })
          const plan = yield* liveTurn(runtime, { answers: [answer], start, prompt: Option.some(prompt) })
          const accepted = { messageId: command.messageId, disposition: Started.make({ turnId: plan.turnId }) }

          yield* commitAs(runtime, command, [
            ...branchTo(state, answer.id),
            Run.TurnStarted.make({ turnId: plan.turnId, answers: [answer.id] })
          ], encodeAccepted(accepted))
          yield* launch(runtime, plan)

          return accepted
        }))
      })

      const selectBranch = Effect.fn("ThreadWriter.selectBranch")(function*(command: SelectBranch) {
        yield* once(command, () => Effect.void, Effect.fnUntraced(function*(runtime) {
          const state = yield* createdThread(command.threadId)
          const live = yield* Ref.get(runtime.live)

          if (Option.isSome(live)) return yield* new ProtocolError.TurnInProgress({ turnId: live.value.plan.turnId })
          if (!Conversation.isVisible(state.conversation, command.leafId)) return yield* new ProtocolError.MessageNotFound({ messageId: command.leafId })

          const moves = command.leafId !== state.conversation.activeLeaf

          yield* commitAs(runtime, command, moves ? [Conversation.BranchSelected.make({ leafId: command.leafId, cause: "person" })] : [], null)

          if (moves) yield* sessions.close(command.threadId)
        }))
      })

      const copyAnchors = (fork: { readonly from: ThreadId.ThreadId; readonly to: ThreadId.ThreadId; readonly messageIds: ReadonlyArray<Ids.MessageId> }) =>
        Effect.forEach(fork.messageIds, (messageId) =>
          Effect.flatMap(Effect.orDie(anchors.anchorOf({ threadId: fork.from, messageId })), Option.match({
            onNone: () => Effect.void,
            onSome: (anchor) => Effect.orDie(anchors.record({ threadId: fork.to, messageIds: [messageId], anchor }))
          })), { discard: true })

      const persistentSource = Effect.fnUntraced(function*(threadId: ThreadId.ThreadId) {
        if (isGhost(threadId)) return yield* new ProtocolError.ThreadIsGhost({ threadId })

        return { state: yield* createdThread(threadId), sourceId: Schema.decodeSync(ThreadId.PersistentThreadId)(threadId) }
      })

      const fork = Effect.fn("ThreadWriter.fork")(function*(command: Fork) {
        const { state: source, sourceId } = yield* persistentSource(command.threadId)

        if (!Conversation.isVisible(source.conversation, command.atMessageId)) return yield* new ProtocolError.MessageNotFound({ messageId: command.atMessageId })

        return yield* once({ ...command, threadId: command.newThreadId }, (reply) => Effect.orDie(decodeForkReply(reply)), Effect.fnUntraced(function*(runtime) {
          const target = yield* snapshot(command.newThreadId)

          if (target.meta.created) return yield* new ProtocolError.ThreadExists({ threadId: command.newThreadId })

          yield* commitAs(runtime, command, ThreadForks.bodies({ source, sourceId, atMessageId: command.atMessageId, quote: command.quote }), command.newThreadId)
          yield* copyAnchors({
            from: command.threadId,
            to: command.newThreadId,
            messageIds: Array.map(ThreadForks.pathTo(source, command.atMessageId), (entry) => entry.message.id)
          })

          return command.newThreadId
        }))
      })

      const endThread = Effect.fnUntraced(function*(threadId: ThreadId.ThreadId) {
        if (isGhost(threadId)) return yield* closeGhost(threadId)

        yield* FiberMap.remove(runs, threadId)
        yield* sessions.close(threadId)
      })

      const threadAction = Effect.fn("ThreadWriter.threadAction")(function*(command: ThreadAction) {
        return yield* once(command, (reply) => Effect.orDie(decodeActionResult(reply)), Effect.fnUntraced(function*(runtime) {
          const state = yield* createdThread(command.threadId)

          if (isGhost(command.threadId) && ThreadActions.needsPersistentThread(command.action)) return yield* new ProtocolError.ThreadIsGhost({ threadId: command.threadId })

          const shareId = Ids.ShareId.make(`share_${yield* random.uuidV4()}`)
          const outcome = ThreadActions.outcome(state, command.action, { shareId, at: yield* DateTime.now })

          yield* commitAs(runtime, command, outcome.bodies, encodeActionResult(outcome.result))

          if (ThreadList.ThreadAction.guards.Delete(command.action)) yield* endThread(command.threadId)

          return outcome.result
        }))
      })

      const appOf = Effect.fnUntraced(function*(command: McpAppCall) {
        const state = yield* createdThread(command.threadId)

        return yield* Effect.fromOption(AppParts.find(state, command.toolCallId)).pipe(Effect.mapError(() => appRefused("unknown-tool-call")))
      })

      const appPermission = Effect.fnUntraced(function*(command: McpAppCall, asking: { readonly app: McpAppPart; readonly tool: MessagePart.ToolIdentity; readonly input: unknown }) {
        const runtime = yield* runtimeOf(command.threadId)
        const current = yield* definitions.current(asking.tool)
        const granted = yield* Effect.orDie(grants.matching({ tool: asking.tool, toolDefinitionHash: current.hash, threadId: command.threadId }))

        if (Option.isSome(granted)) return

        const answer = yield* awaitAnswer(runtime, ChatRequests.appPermission({
          threadId: command.threadId,
          app: asking.app,
          tool: asking.tool,
          toolDefinitionHash: current.hash,
          definitionChanged: yield* definitionChange(command.threadId, asking.tool, current),
          input: asking.input,
          requestId: Ids.RequestId.make(`app:${command.commandId}`),
          at: yield* DateTime.now
        }))
        const response = responseOf(answer)

        if (!Requests.RequestResponse.guards.Allow(response)) return yield* appRefused("denied")
      })

      const callAppTool = Effect.fnUntraced(function*(command: McpAppCall, app: McpAppPart, call: { readonly name: string; readonly arguments: unknown }) {
        const tool = routedToolOf(app, call.name)

        yield* router.describe({ server: app.serverName, name: call.name }).pipe(Effect.mapError(() => appRefused("not-visible-to-app")))
        yield* appPermission(command, { app, tool, input: call.arguments })

        const result = yield* router.callTool({ server: app.serverName, name: call.name, arguments: call.arguments }).pipe(
          Effect.mapError((error) => appRefused("failed", error.message))
        )

        return ToolResult.make({ result: { content: result.content }, isError: result.isError })
      })

      const replayAppCall = (command: McpAppCall) => (reply: Schema.Json) =>
        Apps.McpAppCall.guards.SendMessage(command.call) ? Effect.succeed(AppAccepted.make({})) : Effect.orDie(decodeAppResult(reply))

      const appCallOnce = (command: McpAppCall, work: (runtime: ThreadRuntime) => Effect.Effect<McpAppResult, ProtocolError.McpAppRefused | ProtocolError.ThreadNotFound>) =>
        once(command, replayAppCall(command), work)

      const answerAppCall = Effect.fnUntraced(function*(command: McpAppCall, app: McpAppPart) {
        const caller = appCaller(app, command.caller)

        return yield* Apps.McpAppCall.match(command.call, {
          CallTool: (call) =>
            Effect.flatMap(callAppTool(command, app, call), (result) =>
              appCallOnce(command, (runtime) => Effect.as(commitAs(runtime, command, [], encodeAppResult(result)), result))),
          UpdateModelContext: ({ content }) =>
            appCallOnce(command, (runtime) =>
              Effect.as(commitAs(runtime, { ...command, caller }, [Apps.AppContextUpdated.make({ toolCallId: app.toolCallId, content })], encodeAppResult(AppAccepted.make({}))), AppAccepted.make({}))),
          SendMessage: ({ messageId, parts }) =>
            send({ commandId: command.commandId, threadId: command.threadId, messageId, parts, mode: "queue", settings: {}, caller }).pipe(
              Effect.as(AppAccepted.make({})),
              Effect.catchTag("SendRejected", (rejected) => Effect.fail(appRefused("failed", rejected.reason)))
            )
        })
      })

      const mcpAppCall = Effect.fn("ThreadWriter.mcpAppCall")(function*(command: McpAppCall) {
        const earlier = yield* repliedBefore(command)

        if (Option.isSome(earlier)) return yield* replayAppCall(command)(earlier.value)

        const app = yield* appOf(command)

        return yield* answerAppCall(command, app)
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

      return ThreadWriter.of({
        createThread,
        send,
        stop,
        resumeQueue,
        editQueue,
        respond,
        provideSecret,
        regenerate,
        selectBranch,
        fork,
        threadAction,
        mcpAppCall,
        closeGhost,
        recover: recover()
      })
    })
  )
}
