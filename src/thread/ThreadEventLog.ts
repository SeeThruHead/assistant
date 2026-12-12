import { Actor, Ids, ProtocolError, ThreadEvent, ThreadId, ThreadState } from "@chat-primitives/core/protocol"
import { Array, Clock, Context, DateTime, Effect, Layer, Match, Option, PubSub, Record, Schema, Semaphore, Stream } from "effect"
import { SqlClient, SqlSchema } from "effect/sql"
import { ThreadStorage } from "./ThreadStorage.ts"

export class ThreadEventLogError extends Schema.TaggedError<ThreadEventLogError>()("ThreadEventLogError", {
  cause: Schema.Defect()
}) {}

export const ThreadEventBatch = Schema.Struct({
  threadId: ThreadId.ThreadId,
  device: Schema.NullOr(Actor.Device),
  initiator: Actor.Initiator,
  bodies: Schema.Array(ThreadEvent.ThreadEventBody)
})

export type ThreadEventBatch = typeof ThreadEventBatch.Type

const BodyJson = Schema.fromJsonString(ThreadEvent.ThreadEventBody)

const InitiatorJson = Schema.fromJsonString(Actor.Initiator)

const ReplyJson = Schema.fromJsonString(Schema.Json)

const EventRow = Schema.Struct({
  thread_id: ThreadId.ThreadId,
  seq: Ids.Sequence,
  at: Schema.DateTimeUtcFromMillis,
  device: Schema.NullOr(Actor.Device),
  initiator: InitiatorJson,
  command_id: Schema.NullOr(Ids.CommandId),
  body: BodyJson
})

const eventOfRow = (row: typeof EventRow.Type): ThreadEvent.ThreadEvent =>
  ThreadEvent.ThreadEvent.make({
    threadId: row.thread_id,
    seq: row.seq,
    at: row.at,
    device: row.device,
    initiator: row.initiator,
    commandId: row.command_id,
    body: row.body
  })

const encodeRow = Schema.encodeEffect(EventRow)

const decodeRow = Schema.decodeEffect(EventRow)

const encodeReply = Schema.encodeEffect(ReplyJson)

const previewOf = (body: ThreadEvent.ThreadEventBody): Ids.MessageId | null =>
  Match.value(body).pipe(
    Match.tag("PreviewStarted", ({ messageId }) => messageId),
    Match.tag("PreviewStreamed", ({ messageId }) => messageId),
    Match.orElse(() => null)
  )

const Cursor = Schema.Struct({ threadId: ThreadId.ThreadId, after: Ids.Sequence })

const CommandOfThread = Schema.Struct({ threadId: ThreadId.ThreadId, commandId: Ids.CommandId })

const logFailed = (cause: unknown) => new ThreadEventLogError({ cause })

const isLaterEventOf = (cursor: typeof Cursor.Type) => (event: ThreadEvent.ThreadEvent) =>
  event.threadId === cursor.threadId && event.seq > cursor.after

const isSignalOf = (threadId: ThreadId.ThreadId) => (signal: ThreadEvent.ThreadSignal) => signal.threadId === threadId

const isAhead = (after: Ids.Sequence | undefined, head: Option.Option<Ids.Sequence>) =>
  after !== undefined && after > Option.getOrElse(head, () => 0)

const statements = Effect.gen(function*() {
  const sql = yield* SqlClient.SqlClient

  const nextSeq = SqlSchema.findOne({
    Request: ThreadId.ThreadId,
    Result: Schema.Struct({ last_seq: Ids.Sequence }),
    execute: (threadId) =>
      sql`INSERT INTO thread_sequences (thread_id, last_seq) VALUES (${threadId}, 1)
          ON CONFLICT (thread_id) DO UPDATE SET last_seq = last_seq + 1
          RETURNING last_seq`
  })

  const head = SqlSchema.findOneOption({
    Request: ThreadId.ThreadId,
    Result: Schema.Struct({ last_seq: Ids.Sequence }),
    execute: (threadId) => sql`SELECT last_seq FROM thread_sequences WHERE thread_id = ${threadId}`
  })

  const threads = SqlSchema.findAll({
    Request: Schema.Void,
    Result: Schema.Struct({ thread_id: ThreadId.ThreadId }),
    execute: () => sql`SELECT thread_id FROM thread_sequences ORDER BY thread_id`
  })

  const eventsAfter = SqlSchema.findAll({
    Request: Cursor,
    Result: EventRow,
    execute: ({ threadId, after }) =>
      sql`SELECT thread_id, seq, at, device, initiator, command_id, body FROM thread_events
          WHERE thread_id = ${threadId} AND seq > ${after}
          ORDER BY seq`
  })

  const replyOf = SqlSchema.findOneOption({
    Request: CommandOfThread,
    Result: Schema.Struct({ reply: ReplyJson }),
    execute: ({ threadId, commandId }) =>
      sql`SELECT reply FROM thread_commands WHERE command_id = ${commandId} AND thread_id = ${threadId}`
  })

  const previewedIds = SqlSchema.findAll({
    Request: ThreadId.ThreadId,
    Result: Schema.Struct({ preview_of: Ids.MessageId }),
    execute: (threadId) =>
      sql`SELECT DISTINCT preview_of FROM thread_events WHERE thread_id = ${threadId} AND preview_of IS NOT NULL`
  })

  const insertEvent = (row: typeof EventRow.Encoded, indexed: { readonly kind: string; readonly previewOf: Ids.MessageId | null }) =>
    sql`INSERT INTO thread_events ${sql.insert({ ...row, kind: indexed.kind, preview_of: indexed.previewOf })}`

  const insertCommand = (command: { readonly threadId: ThreadId.ThreadId; readonly commandId: Ids.CommandId; readonly at: number; readonly reply: string }) =>
    sql`INSERT INTO thread_commands ${
      sql.insert({ command_id: command.commandId, thread_id: command.threadId, at: command.at, reply: command.reply })
    }`

  const deletePreviews = (threadId: ThreadId.ThreadId, messageIds: ReadonlyArray<Ids.MessageId>) =>
    sql`DELETE FROM thread_events WHERE thread_id = ${threadId} AND preview_of IN ${sql.in(messageIds)}`

  const deleteThread = (threadId: ThreadId.ThreadId) =>
    Effect.all([
      sql`DELETE FROM thread_events WHERE thread_id = ${threadId}`,
      sql`DELETE FROM thread_commands WHERE thread_id = ${threadId}`,
      sql`DELETE FROM thread_sequences WHERE thread_id = ${threadId}`
    ], { discard: true })

  return {
    withTransaction: sql.withTransaction,
    nextSeq,
    head,
    threads,
    eventsAfter,
    replyOf,
    previewedIds,
    insertEvent,
    insertCommand,
    deletePreviews,
    deleteThread
  }
})

export class ThreadEventLog extends Context.Service<ThreadEventLog, {
  append(batch: ThreadEventBatch): Effect.Effect<ReadonlyArray<ThreadEvent.ThreadEvent>, ThreadEventLogError>
  commit(command: ThreadEventBatch & {
    readonly commandId: Ids.CommandId
    readonly reply: Schema.Json
  }): Effect.Effect<ReadonlyArray<ThreadEvent.ThreadEvent>, ThreadEventLogError>
  replyOf(command: { readonly threadId: ThreadId.ThreadId; readonly commandId: Ids.CommandId }): Effect.Effect<
    Option.Option<Schema.Json>,
    ThreadEventLogError
  >
  signal(signal: ThreadEvent.ThreadSignal): Effect.Effect<void>
  follow(cursor: { readonly threadId: ThreadId.ThreadId; readonly after?: Ids.Sequence }): Stream.Stream<
    ThreadEvent.ThreadStreamItem,
    ProtocolError.CursorExpired | ThreadEventLogError
  >
  snapshot(threadId: ThreadId.ThreadId): Effect.Effect<ThreadState.ThreadState, ThreadEventLogError>
  readonly durableThreads: Effect.Effect<ReadonlyArray<ThreadId.ThreadId>, ThreadEventLogError>
  readonly changedThreads: Stream.Stream<ThreadId.ThreadId>
  compact(threadId: ThreadId.ThreadId): Effect.Effect<void, ThreadEventLogError>
  forget(threadId: ThreadId.GhostThreadId): Effect.Effect<void, ThreadEventLogError>
}>()("sth-pocket/assistant/thread/ThreadEventLog") {
  static readonly layer = Layer.effect(
    ThreadEventLog,
    Effect.gen(function*() {
      const stores = yield* ThreadStorage.build(statements)
      const appended = yield* PubSub.unbounded<ThreadEvent.ThreadEvent>()
      const signals = yield* PubSub.sliding<ThreadEvent.ThreadSignal>(1024)
      const oneWriter = yield* Semaphore.make(1)

      const storeOf = (threadId: ThreadId.ThreadId) => ThreadStorage.storeOf(threadId, stores)

      const insertBody = Effect.fnUntraced(function*(
        batch: ThreadEventBatch & { readonly commandId: Ids.CommandId | null; readonly at: number },
        body: ThreadEvent.ThreadEventBody
      ) {
        const store = storeOf(batch.threadId)
        const { last_seq: seq } = yield* store.nextSeq(batch.threadId)
        const event = ThreadEvent.ThreadEvent.make({
          threadId: batch.threadId,
          seq,
          at: DateTime.makeUnsafe(batch.at),
          device: batch.device,
          initiator: batch.initiator,
          commandId: batch.commandId,
          body
        })
        const row = yield* encodeRow({
          thread_id: event.threadId,
          seq: event.seq,
          at: event.at,
          device: event.device,
          initiator: event.initiator,
          command_id: event.commandId,
          body: event.body
        })

        yield* store.insertEvent(row, { kind: body._tag, previewOf: previewOf(body) })

        return eventOfRow(yield* decodeRow(row))
      })

      const insertBatch = (batch: ThreadEventBatch & { readonly commandId: Ids.CommandId | null; readonly at: number }) =>
        Effect.forEach(batch.bodies, (body) => insertBody(batch, body))

      const announce = (events: ReadonlyArray<ThreadEvent.ThreadEvent>) => PubSub.publishAll(appended, events)

      const append = Effect.fn("ThreadEventLog.append")(
        function*(batch: ThreadEventBatch) {
          const at = yield* Clock.currentTimeMillis
          const events = yield* storeOf(batch.threadId).withTransaction(insertBatch({ ...batch, commandId: null, at }))

          yield* announce(events)

          return events
        },
        oneWriter.withPermits(1),
        Effect.mapError(logFailed)
      )

      const commitOnce = Effect.fnUntraced(function*(
        command: ThreadEventBatch & { readonly commandId: Ids.CommandId; readonly reply: Schema.Json; readonly at: number }
      ) {
        const reply = yield* encodeReply(command.reply)

        yield* storeOf(command.threadId).insertCommand({ ...command, reply })

        return yield* insertBatch(command)
      })

      const commit = Effect.fn("ThreadEventLog.commit")(
        function*(command: ThreadEventBatch & { readonly commandId: Ids.CommandId; readonly reply: Schema.Json }) {
          const at = yield* Clock.currentTimeMillis
          const events = yield* storeOf(command.threadId).withTransaction(commitOnce({ ...command, at }))

          yield* announce(events)

          return events
        },
        oneWriter.withPermits(1),
        Effect.mapError(logFailed)
      )

      const replyOf = Effect.fn("ThreadEventLog.replyOf")(
        function*(command: typeof CommandOfThread.Type) {
          const row = yield* storeOf(command.threadId).replyOf(command)

          return Option.map(row, ({ reply }) => reply)
        },
        Effect.mapError(logFailed)
      )

      const signal = (signal: ThreadEvent.ThreadSignal) => Effect.asVoid(PubSub.publish(signals, signal))

      const storedEvents = Effect.fnUntraced(function*(cursor: typeof Cursor.Type) {
        const rows = yield* storeOf(cursor.threadId).eventsAfter(cursor)

        return Array.map(rows, eventOfRow)
      }, Effect.mapError(logFailed))

      const refuseCursorAhead = Effect.fnUntraced(function*(cursor: { readonly threadId: ThreadId.ThreadId; readonly after?: Ids.Sequence }) {
        const head = yield* storeOf(cursor.threadId).head(cursor.threadId).pipe(
          Effect.map(Option.map(({ last_seq }) => last_seq)),
          Effect.mapError(logFailed)
        )

        if (isAhead(cursor.after, head)) {
          return yield* new ProtocolError.CursorExpired({ threadId: cursor.threadId, head: Option.getOrNull(head) })
        }
      })

      const storedThenLive = Effect.fnUntraced(function*(requested: { readonly threadId: ThreadId.ThreadId; readonly after?: Ids.Sequence }) {
        yield* refuseCursorAhead(requested)

        const cursor = { threadId: requested.threadId, after: requested.after ?? Ids.Sequence.make(0) }
        const liveEvents = yield* PubSub.subscribe(appended)
        const liveSignals = yield* PubSub.subscribe(signals)
        const stored = yield* storedEvents(cursor)
        const lastStored = Option.match(Array.last(stored), { onNone: () => cursor.after, onSome: (event) => event.seq })
        const laterEvents = Stream.fromSubscription(liveEvents).pipe(
          Stream.filter(isLaterEventOf({ threadId: cursor.threadId, after: lastStored }))
        )
        const signalsOfThread = Stream.fromSubscription(liveSignals).pipe(Stream.filter(isSignalOf(cursor.threadId)))

        return Stream.concat(
          Stream.fromIterable<ThreadEvent.ThreadStreamItem>(stored),
          Stream.merge(laterEvents, signalsOfThread)
        )
      })

      const follow = (cursor: { readonly threadId: ThreadId.ThreadId; readonly after?: Ids.Sequence }) =>
        Stream.unwrap(storedThenLive(cursor))

      const snapshot = Effect.fn("ThreadEventLog.snapshot")(function*(threadId: ThreadId.ThreadId) {
        const events = yield* storedEvents({ threadId, after: Ids.Sequence.make(0) })

        return ThreadState.replay(ThreadState.empty(threadId), events)
      })

      const compactSettledPreviews = Effect.fnUntraced(function*(threadId: ThreadId.ThreadId) {
        const store = storeOf(threadId)
        const state = yield* snapshot(threadId)
        const previewed = yield* store.previewedIds(threadId).pipe(Effect.mapError(logFailed))
        const finished = Array.filter(
          Array.map(previewed, ({ preview_of }) => preview_of),
          (id) => !Record.has(state.run.previews, id)
        )

        if (Array.isArrayNonEmpty(finished)) yield* store.deletePreviews(threadId, finished).pipe(Effect.mapError(logFailed))
      })

      const compact = Effect.fn("ThreadEventLog.compact")(
        function*(threadId: ThreadId.ThreadId) {
          yield* compactSettledPreviews(threadId)
        },
        oneWriter.withPermits(1)
      )

      const forget = Effect.fn("ThreadEventLog.forget")(
        function*(threadId: ThreadId.GhostThreadId) {
          yield* stores.volatile.withTransaction(stores.volatile.deleteThread(threadId))
        },
        oneWriter.withPermits(1),
        Effect.mapError(logFailed)
      )

      const durableThreads = stores.durable.threads(undefined).pipe(
        Effect.map(Array.map(({ thread_id }) => thread_id)),
        Effect.mapError(logFailed),
        Effect.withSpan("ThreadEventLog.durableThreads")
      )

      const changedThreads = Stream.fromPubSub(appended).pipe(Stream.map((event) => event.threadId))

      return ThreadEventLog.of({ append, commit, replyOf, signal, follow, snapshot, durableThreads, changedThreads, compact, forget })
    })
  )
}
