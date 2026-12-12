import { Array, Effect, Layer, Option, pipe, PubSub, Record, Stream } from "effect"
import { RpcTest } from "effect/rpc"
import * as Conversation from "../Conversation.ts"
import type { CommandId, MessageId, RequestId, Sequence } from "../Ids.ts"
import { Processing } from "../Processing.ts"
import {
  CursorExpired,
  McpAppRefused,
  MessageNotFound,
  QueueItemNotFound,
  QueueItemStarted,
  RequestClosed,
  RequestMismatch,
  SendRejected,
  ThreadIsGhost,
  TurnInProgress
} from "../ProtocolError.ts"
import * as Requests from "../Requests.ts"
import * as Run from "../Run.ts"
import { type QueueEdit, type SendTurn, TurnDisposition, type TurnAccepted } from "../Rpcs.ts"
import type { GhostBranching, ServerInfo } from "../ServerInfo.ts"
import { ThreadEventBody } from "../ThreadEvent.ts"
import { type GhostThreadId, isGhost, type PersistentThreadId, type ThreadId } from "../ThreadId.ts"
import { ThreadAction, ThreadActionResult } from "../ThreadList.ts"
import * as ThreadMeta from "../ThreadMeta.ts"
import type * as ThreadState from "../ThreadState.ts"
import { ContractHarness, ContractRpcs } from "./ContractHarness.ts"
import { ReferenceBackend } from "./ReferenceBackend.ts"
import * as ReferenceThread from "./ReferenceThread.ts"

const serverInfo = (ghostBranching: GhostBranching): ServerInfo => ({
  protocol: "chat-primitives/2",
  capabilities: {
    ghostThreads: true,
    ghostBranching,
    search: false,
    importArchive: false,
    preflight: true,
    grants: false,
    cryptoShred: false,
    approvalAuthority: false
  },
  defaults: { stopCascade: "none", redaction: "backend", privacyFloor: "any", voiceChannelKinds: [] },
  limits: { maxUploadBytes: 0, chunkSize: 0 }
})

const done = ThreadActionResult.cases.Done.make({})

const requireIdle = (state: ThreadState.ThreadState): Effect.Effect<void, TurnInProgress> =>
  Option.match(ReferenceThread.openTurn(state), {
    onNone: () => Effect.void,
    onSome: ({ turnId }) => Effect.fail(new TurnInProgress({ turnId }))
  })

const requireVisible = (state: ThreadState.ThreadState, messageId: MessageId): Effect.Effect<void, MessageNotFound> =>
  Conversation.isVisible(state.conversation, messageId) ? Effect.void : Effect.fail(new MessageNotFound({ messageId }))

const requireKnown = (state: ThreadState.ThreadState, messageId: MessageId): Effect.Effect<void, MessageNotFound> =>
  Conversation.knows(state.conversation, messageId) ? Effect.void : Effect.fail(new MessageNotFound({ messageId }))

const hasPrompt = (state: ThreadState.ThreadState, messageId: MessageId): boolean =>
  Option.isSome(
    Option.flatMap(Record.get(state.conversation.messages, messageId), (entry) =>
      Option.fromNullOr(entry.message.parentId)
    )
  )

const requireAnswer = (state: ThreadState.ThreadState, messageId: MessageId): Effect.Effect<void, MessageNotFound> =>
  hasPrompt(state, messageId) ? Effect.void : Effect.fail(new MessageNotFound({ messageId }))

const openEntry = (
  state: ThreadState.ThreadState,
  requestId: RequestId
): Effect.Effect<Requests.RequestEntry, RequestClosed | RequestMismatch> =>
  Option.match(Record.get(state.requests.entries, requestId), {
    onNone: () => Effect.fail(new RequestMismatch({ requestId, expected: "a request opened in this thread" })),
    onSome: (entry) =>
      Requests.isOpen(entry)
        ? Effect.succeed(entry)
        : Effect.fail(new RequestClosed({ requestId, status: entry.status }))
  })

const queueEditPlan = (
  state: ThreadState.ThreadState,
  edit: QueueEdit
): Effect.Effect<ReferenceThread.Decision, QueueItemStarted | QueueItemNotFound> => {
  if (state.run.queue.some((item) => item.id === edit.id)) return Effect.succeed(ReferenceThread.editQueue(edit))
  if (Conversation.knows(state.conversation, edit.id)) return Effect.fail(new QueueItemStarted({ id: edit.id }))

  return Effect.fail(new QueueItemNotFound({ id: edit.id }))
}

const turnStarted = (draft: ReferenceThread.Draft): Option.Option<typeof Run.TurnStarted.Type> =>
  Array.findFirst(
    draft.events.map((event) => event.body),
    ThreadEventBody.guards.TurnStarted
  )

const turnSteered = (draft: ReferenceThread.Draft): Option.Option<typeof Run.TurnSteered.Type> =>
  Array.findFirst(
    draft.events.map((event) => event.body),
    ThreadEventBody.guards.TurnSteered
  )

const queuePosition = (draft: ReferenceThread.Draft, messageId: MessageId): number =>
  Option.getOrElse(
    Array.findFirstIndex(draft.state.run.queue, (item) => item.id === messageId),
    () => 0
  )

const sent = (draft: ReferenceThread.Draft, messageId: MessageId): TurnAccepted => ({
  messageId,
  disposition: pipe(
    turnSteered(draft),
    Option.map(({ turnId }) => TurnDisposition.cases.Steered.make({ turnId })),
    Option.orElse(() =>
      pipe(
        turnStarted(draft),
        Option.filter(({ answers }) => answers.includes(messageId)),
        Option.map(({ turnId }) => TurnDisposition.cases.Started.make({ turnId }))
      )
    ),
    Option.getOrElse(() => TurnDisposition.cases.Queued.make({ position: queuePosition(draft, messageId) }))
  )
})

const regenerated = (draft: ReferenceThread.Draft, messageId: MessageId): TurnAccepted => ({
  messageId,
  disposition: Option.match(turnStarted(draft), {
    onNone: () => TurnDisposition.cases.Queued.make({ position: 0 }),
    onSome: ({ turnId }) => TurnDisposition.cases.Started.make({ turnId })
  })
})

const refuseGhost = (threadId: ThreadId): Effect.Effect<void, ThreadIsGhost> =>
  isGhost(threadId) ? Effect.fail(new ThreadIsGhost({ threadId })) : Effect.void

const isPastHead = (after: Sequence | undefined, head: Sequence | null): boolean => {
  if (after === undefined) return false
  if (head === null) return after > 0

  return after > head
}

export const handlers = ContractRpcs.toLayer(
  Effect.gen(function* () {
    const backend = yield* ReferenceBackend

    const refusesBranching = (threadId: ThreadId): threadId is GhostThreadId =>
      backend.ghostBranching === "refused" && isGhost(threadId)

    const refuseBranching = (threadId: ThreadId): Effect.Effect<void, ThreadIsGhost> =>
      refusesBranching(threadId) ? Effect.fail(new ThreadIsGhost({ threadId })) : Effect.void

    const transact = <E>(
      command: { readonly threadId: ThreadId; readonly commandId: CommandId },
      plan: (state: ThreadState.ThreadState) => Effect.Effect<ReferenceThread.Decision, E>
    ) => backend.transact({ threadId: command.threadId, origin: ReferenceThread.personOrigin(command.commandId), plan })

    const act = (
      command: { readonly threadId: ThreadId; readonly commandId: CommandId },
      decision: ReferenceThread.Decision
    ) => transact(command, () => Effect.succeed(decision)).pipe(Effect.asVoid)

    const checkParent = (
      state: ThreadState.ThreadState,
      payload: SendTurn,
      parentId: MessageId
    ): Effect.Effect<void, SendRejected | ThreadIsGhost> => {
      if (!Conversation.knows(state.conversation, parentId)) {
        return Effect.fail(new SendRejected({ reason: "parent-not-found" }))
      }
      if (parentId === state.conversation.activeLeaf) return Effect.void

      return refuseBranching(payload.threadId)
    }

    const sendPlan = (state: ThreadState.ThreadState, payload: SendTurn) =>
      Option.match(Option.fromUndefinedOr(payload.parentId), {
        onNone: () => Effect.void,
        onSome: (parentId) => checkParent(state, payload, parentId)
      }).pipe(
        Effect.as(
          ReferenceThread.send({
            id: payload.messageId,
            parts: payload.parts,
            parentId: Option.fromUndefinedOr(payload.parentId),
            mode: payload.mode,
            settings: payload.settings
          })
        )
      )

    const forkFrom = (fork: {
      readonly source: PersistentThreadId
      readonly atMessageId: MessageId
      readonly newThreadId: PersistentThreadId
      readonly commandId: CommandId
    }) =>
      backend.read(fork.source).pipe(
        Effect.flatMap((source) => requireKnown(source.state, fork.atMessageId)),
        Effect.andThen(
          backend.create({
            threadId: fork.newThreadId,
            origin: ReferenceThread.personOrigin(fork.commandId),
            decision: ReferenceThread.push(
              ThreadMeta.ThreadCreated.make({
                forkedFrom: { threadId: fork.source, atMessageId: fork.atMessageId },
                compareGroup: null,
                settings: ReferenceThread.defaultSettings
              })
            )
          })
        ),
        Effect.as(fork.newThreadId)
      )

    const toolRefused = (threadId: ThreadId) =>
      backend.read(threadId).pipe(Effect.andThen(Effect.fail(new McpAppRefused({ reason: "unknown-tool-call" }))))

    const subscription = Effect.fn("ReferenceHandlers.subscription")(function* (
      threadId: ThreadId,
      after: Sequence | undefined
    ) {
      const live = yield* PubSub.subscribe(backend.events)
      const stored = yield* backend.read(threadId)
      const head = stored.state.cursor
      if (isPastHead(after, head)) return yield* new CursorExpired({ threadId, head })

      return Stream.concat(
        Stream.fromIterable(stored.log.filter((event) => event.seq > (after ?? 0))),
        Stream.fromSubscription(live).pipe(
          Stream.filter((event) => event.threadId === threadId && event.seq > (head ?? 0))
        )
      )
    })

    return ContractRpcs.of({
      createThread: ({ commandId, threadId, compareGroup, settings }) =>
        backend.create({
          threadId,
          origin: ReferenceThread.personOrigin(commandId),
          decision: ReferenceThread.push(
            ThreadMeta.ThreadCreated.make({
              forkedFrom: null,
              compareGroup: compareGroup ?? null,
              settings: settings ?? ReferenceThread.defaultSettings
            })
          )
        }),
      threadAction: (command) =>
        ThreadAction.match(command.action, {
          Rename: ({ title }) => act(command, ReferenceThread.rename(title)).pipe(Effect.as(done)),
          Share: () =>
            refuseGhost(command.threadId).pipe(Effect.andThen(backend.read(command.threadId)), Effect.as(done)),
          SetRetention: () =>
            refuseGhost(command.threadId).pipe(Effect.andThen(backend.read(command.threadId)), Effect.as(done)),
          SetSettings: () => backend.read(command.threadId).pipe(Effect.as(done)),
          RevokeShare: () => backend.read(command.threadId).pipe(Effect.as(done)),
          Delete: () => backend.read(command.threadId).pipe(Effect.as(done))
        }),
      selectBranch: (command) =>
        transact(command, (state) =>
          refuseBranching(command.threadId).pipe(
            Effect.andThen(requireIdle(state)),
            Effect.andThen(requireVisible(state, command.leafId)),
            Effect.as(ReferenceThread.selectBranch(command.leafId))
          )
        ).pipe(Effect.asVoid),
      fork: ({ commandId, threadId, atMessageId, newThreadId }) =>
        isGhost(threadId)
          ? Effect.fail(new ThreadIsGhost({ threadId }))
          : forkFrom({ source: threadId, atMessageId, newThreadId, commandId }),
      send: (payload) =>
        transact(payload, (state) => sendPlan(state, payload)).pipe(
          Effect.map((draft) => sent(draft, payload.messageId))
        ),
      regenerate: (command) =>
        transact(command, (state) =>
          refuseBranching(command.threadId).pipe(
            Effect.andThen(requireIdle(state)),
            Effect.andThen(requireAnswer(state, command.messageId)),
            Effect.as(ReferenceThread.regenerate(command.messageId))
          )
        ).pipe(Effect.map((draft) => regenerated(draft, command.messageId))),
      stop: (command) => act(command, ReferenceThread.stop(command.queue)),
      resumeQueue: (command) => act(command, ReferenceThread.resumeQueue),
      editQueue: (command) => transact(command, (state) => queueEditPlan(state, command.edit)).pipe(Effect.asVoid),
      respond: (command) =>
        transact(command, (state) =>
          openEntry(state, command.requestId).pipe(
            Effect.filterOrFail(
              (entry) => Requests.accepts(entry.request.body, command.response),
              (entry) => new RequestMismatch({ requestId: command.requestId, expected: entry.request.body._tag })
            ),
            Effect.as(
              ReferenceThread.resolve(
                command.requestId,
                Requests.Resolution.cases.Responded.make({ response: command.response, by: command.by })
              )
            )
          )
        ).pipe(Effect.asVoid),
      provideSecret: (command) =>
        transact(command, (state) =>
          openEntry(state, command.requestId).pipe(
            Effect.filterOrFail(
              (entry) => Requests.RequestBody.guards.Secret(entry.request.body),
              () => new RequestMismatch({ requestId: command.requestId, expected: "Secret" })
            ),
            Effect.as(
              ReferenceThread.resolve(
                command.requestId,
                Requests.Resolution.cases.SecretProvided.make({ by: command.by })
              )
            )
          )
        ).pipe(Effect.asVoid),
      mcpAppCall: ({ threadId }) => toolRefused(threadId),
      subscribe: ({ threadId, after }) => Stream.unwrap(subscription(threadId, after)),
      snapshot: ({ threadId }) => backend.read(threadId).pipe(Effect.map((stored) => stored.state)),
      preflight: ({ threadId }) =>
        backend.read(threadId).pipe(
          Effect.as({
            inputTokens: 0,
            contextWindow: 200_000,
            processing: Processing.cases.Device.make({}),
            manifest: []
          })
        ),
      readResource: ({ threadId }) => toolRefused(threadId),
      serverInfo: () => Effect.succeed(serverInfo(backend.ghostBranching)),
      settingsDescriptor: () => Effect.succeed({ fields: [], presets: [] })
    })
  })
)

export const harness = (ghostBranching: GhostBranching) =>
  Layer.effect(
    ContractHarness,
    Effect.gen(function* () {
      const backend = yield* ReferenceBackend
      const client = yield* RpcTest.makeClient(ContractRpcs)

      const asAgent = (threadId: ThreadId, decision: ReferenceThread.Decision) =>
        backend
          .transact({ threadId, origin: ReferenceThread.agentOrigin, plan: () => Effect.succeed(decision) })
          .pipe(Effect.orDie, Effect.asVoid)

      return ContractHarness.of({
        client,
        agent: {
          streamPreview: (threadId, text) => asAgent(threadId, ReferenceThread.streamPreview(text)),
          finishTurn: (threadId) =>
            asAgent(threadId, ReferenceThread.finishTurn(Run.TurnOutcome.cases.Completed.make({}))),
          openRequest: (threadId, body) => asAgent(threadId, ReferenceThread.openRequest(body)),
          supersede: (threadId, messageIds) => asAgent(threadId, ReferenceThread.retractWithinTurn(messageIds))
        },
        restart: backend.restart
      })
    })
  ).pipe(Layer.provide(handlers), Layer.provideMerge(ReferenceBackend.layer(ghostBranching)))
