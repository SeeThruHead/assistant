import { Context, Effect, Layer, Option, PubSub, Record, SynchronizedRef } from "effect"
import type { CommandId } from "../Ids.ts"
import { ThreadExists, ThreadNotFound } from "../ProtocolError.ts"
import type { GhostBranching } from "../ServerInfo.ts"
import type { ThreadEvent } from "../ThreadEvent.ts"
import { isGhost, type ThreadId } from "../ThreadId.ts"
import * as ThreadState from "../ThreadState.ts"
import { type Decision, type Draft, decide, type Origin } from "./ReferenceThread.ts"

export type Stored = {
  readonly log: ReadonlyArray<ThreadEvent>
  readonly state: ThreadState.ThreadState
}

type Store = {
  readonly threads: Readonly<Record<ThreadId, Stored>>
  readonly done: Readonly<Record<CommandId, Draft>>
}

export type Transaction<E> = {
  readonly threadId: ThreadId
  readonly origin: Origin
  readonly plan: (state: ThreadState.ThreadState) => Effect.Effect<Decision, E>
}

export type Creation = {
  readonly threadId: ThreadId
  readonly origin: Origin
  readonly decision: Decision
}

const unborn = (threadId: ThreadId): Stored => ({ log: [], state: ThreadState.empty(threadId) })

const doneBefore = (store: Store, origin: Origin): Option.Option<Draft> =>
  Option.flatMap(Option.fromNullOr(origin.commandId), (commandId) => Record.get(store.done, commandId))

const recorded = (store: Store, draft: Draft, previous: Stored): Store => ({
  threads: Record.set(store.threads, draft.state.threadId, {
    log: [...previous.log, ...draft.events],
    state: draft.state
  }),
  done: Option.match(Option.fromNullOr(draft.origin.commandId), {
    onNone: () => store.done,
    onSome: (commandId) => Record.set(store.done, commandId, draft)
  })
})

export class ReferenceBackend extends Context.Service<
  ReferenceBackend,
  {
    readonly ghostBranching: GhostBranching
    readonly events: PubSub.PubSub<ThreadEvent>
    readonly read: (threadId: ThreadId) => Effect.Effect<Stored, ThreadNotFound>
    readonly create: (creation: Creation) => Effect.Effect<void, ThreadExists>
    readonly transact: <E>(transaction: Transaction<E>) => Effect.Effect<Draft, E | ThreadNotFound>
    readonly restart: Effect.Effect<void>
  }
>()("chat-primitives/protocol/testing/ReferenceBackend") {
  static readonly make = Effect.fn("ReferenceBackend.make")(function* (ghostBranching: GhostBranching) {
    const store = yield* SynchronizedRef.make<Store>({ threads: {}, done: {} })
    const events = yield* PubSub.unbounded<ThreadEvent>()

    const commit = (current: Store, draft: Draft, previous: Stored) =>
      PubSub.publishAll(events, draft.events).pipe(Effect.as([draft, recorded(current, draft, previous)] as const))

    const transactIn = <E>(current: Store, transaction: Transaction<E>) =>
      Option.match(Record.get(current.threads, transaction.threadId), {
        onNone: () => Effect.fail(new ThreadNotFound({ threadId: transaction.threadId })),
        onSome: (previous) =>
          transaction
            .plan(previous.state)
            .pipe(
              Effect.flatMap((decision) =>
                commit(current, decide(previous.state, transaction.origin, decision), previous)
              )
            )
      })

    const createIn = (current: Store, creation: Creation) =>
      Record.has(current.threads, creation.threadId)
        ? Effect.fail(new ThreadExists({ threadId: creation.threadId }))
        : commit(
            current,
            decide(ThreadState.empty(creation.threadId), creation.origin, creation.decision),
            unborn(creation.threadId)
          )

    const earlierResult = (current: Store, origin: Origin) =>
      Option.map(doneBefore(current, origin), (draft) => Effect.succeed([draft, current] as const))

    return ReferenceBackend.of({
      ghostBranching,
      events,
      read: (threadId) =>
        SynchronizedRef.get(store).pipe(
          Effect.flatMap((current) =>
            Effect.fromOption(Record.get(current.threads, threadId), () => new ThreadNotFound({ threadId }))
          )
        ),
      create: (creation) =>
        SynchronizedRef.modifyEffect(store, (current) =>
          Option.getOrElse(earlierResult(current, creation.origin), () => createIn(current, creation))
        ).pipe(Effect.asVoid),
      transact: <E>(transaction: Transaction<E>): Effect.Effect<Draft, E | ThreadNotFound> =>
        SynchronizedRef.modifyEffect(store, (current): Effect.Effect<readonly [Draft, Store], E | ThreadNotFound> =>
          Option.getOrElse(earlierResult(current, transaction.origin), () => transactIn(current, transaction))
        ),
      restart: SynchronizedRef.update(store, (current) => ({
        ...current,
        threads: Record.filter(current.threads, (_stored, threadId) => !isGhost(threadId))
      }))
    })
  })

  static readonly layer = (ghostBranching: GhostBranching) =>
    Layer.effect(ReferenceBackend, ReferenceBackend.make(ghostBranching))
}
