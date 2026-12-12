import { Array, Clock, Context, Data, Effect, Layer, Option, PubSub, Schema, Semaphore, Stream } from "effect"
import { SqlClient, SqlSchema } from "effect/sql"
import { TurnId } from "../conversation/Conversation.ts"
import { ThreadId } from "./Thread.ts"

export const CommandId = Schema.NonEmptyString.pipe(Schema.brand("CommandId"))
export type CommandId = typeof CommandId.Type

export const ThreadSeq = Schema.Int.check(Schema.isGreaterThanOrEqualTo(0)).pipe(Schema.brand("ThreadSeq"))
export type ThreadSeq = typeof ThreadSeq.Type

export const NewThreadEvent = Schema.Struct({
  thread: ThreadId,
  origin: Schema.NonEmptyString,
  kind: Schema.NonEmptyString,
  command: Schema.optional(CommandId),
  streamedFor: Schema.optional(TurnId),
  body: Schema.Json
})

export type NewThreadEvent = typeof NewThreadEvent.Type

export const ThreadEvent = Schema.Struct({
  thread: ThreadId,
  seq: ThreadSeq,
  at: Schema.Number,
  origin: Schema.NonEmptyString,
  kind: Schema.NonEmptyString,
  command: Schema.Option(CommandId),
  body: Schema.Json
})

export type ThreadEvent = typeof ThreadEvent.Type

export type AppendOutcome = Data.TaggedEnum<{
  Appended: { readonly event: ThreadEvent }
  Duplicate: { readonly seq: ThreadSeq }
}>

export const AppendOutcome = Data.taggedEnum<AppendOutcome>()

export class ThreadEventLogError extends Schema.TaggedError<ThreadEventLogError>()("ThreadEventLogError", {
  cause: Schema.Defect()
}) {}

export class CursorExpired extends Schema.TaggedError<CursorExpired>()("CursorExpired", {
  thread: ThreadId,
  after: ThreadSeq
}) {}

const BodyJson = Schema.fromJsonString(Schema.Json)

const encodeBody = Schema.encodeEffect(BodyJson)

const decodeBody = Schema.decodeEffect(BodyJson)

const EventRow = Schema.Struct({
  thread_id: ThreadId,
  seq: ThreadSeq,
  at: Schema.Number,
  origin: Schema.NonEmptyString,
  kind: Schema.NonEmptyString,
  command_id: Schema.OptionFromNullOr(CommandId),
  body: BodyJson
})

const eventOfRow = (row: typeof EventRow.Type): ThreadEvent => ({
  thread: row.thread_id,
  seq: row.seq,
  at: row.at,
  origin: row.origin,
  kind: row.kind,
  command: row.command_id,
  body: row.body
})

const Cursor = Schema.Struct({ thread: ThreadId, after: ThreadSeq })

const TurnOfThread = Schema.Struct({ thread: ThreadId, turn: TurnId })

const logFailed = (cause: unknown) => new ThreadEventLogError({ cause })

const isLaterEventOf = (cursor: typeof Cursor.Type) => (event: ThreadEvent) =>
  event.thread === cursor.thread && event.seq > cursor.after

export const threadEventLogMigrations = {
  "0002_create_thread_events": Effect.gen(function*() {
    const sql = yield* SqlClient.SqlClient

    yield* sql`
      CREATE TABLE thread_sequences (
        thread_id TEXT PRIMARY KEY,
        last_seq INTEGER NOT NULL
      )
    `
    yield* sql`
      CREATE TABLE thread_events (
        thread_id TEXT NOT NULL,
        seq INTEGER NOT NULL,
        at INTEGER NOT NULL,
        origin TEXT NOT NULL,
        kind TEXT NOT NULL,
        command_id TEXT UNIQUE,
        streamed_for_turn TEXT,
        body TEXT NOT NULL,
        PRIMARY KEY (thread_id, seq)
      )
    `
    yield* sql`CREATE INDEX thread_events_streamed ON thread_events (thread_id, streamed_for_turn)`
    yield* sql`
      CREATE TABLE thread_compactions (
        thread_id TEXT NOT NULL,
        first_seq INTEGER NOT NULL,
        last_seq INTEGER NOT NULL
      )
    `
  })
}

export class ThreadEventLog extends Context.Service<ThreadEventLog, {
  append(event: NewThreadEvent): Effect.Effect<AppendOutcome, ThreadEventLogError>
  follow(cursor: { readonly thread: ThreadId; readonly after: ThreadSeq }): Stream.Stream<
    ThreadEvent,
    CursorExpired | ThreadEventLogError
  >
  compactTurn(turn: { readonly thread: ThreadId; readonly turn: TurnId }): Effect.Effect<void, ThreadEventLogError>
}>()("sth-pocket/assistant/thread/ThreadEventLog") {
  static readonly layer = Layer.effect(
    ThreadEventLog,
    Effect.gen(function*() {
      const sql = yield* SqlClient.SqlClient
      const appended = yield* PubSub.unbounded<ThreadEvent>()
      const oneWriter = yield* Semaphore.make(1)

      const seqOfCommand = SqlSchema.findOneOption({
        Request: CommandId,
        Result: Schema.Struct({ seq: ThreadSeq }),
        execute: (command) => sql`SELECT seq FROM thread_events WHERE command_id = ${command}`
      })

      const nextSeq = SqlSchema.findOne({
        Request: ThreadId,
        Result: Schema.Struct({ last_seq: ThreadSeq }),
        execute: (thread) =>
          sql`INSERT INTO thread_sequences (thread_id, last_seq) VALUES (${thread}, 1)
              ON CONFLICT (thread_id) DO UPDATE SET last_seq = last_seq + 1
              RETURNING last_seq`
      })

      const eventsAfter = SqlSchema.findAll({
        Request: Cursor,
        Result: EventRow,
        execute: ({ thread, after }) =>
          sql`SELECT thread_id, seq, at, origin, kind, command_id, body FROM thread_events
              WHERE thread_id = ${thread} AND seq > ${after}
              ORDER BY seq`
      })

      const compactionCovering = SqlSchema.findOneOption({
        Request: Cursor,
        Result: Schema.Struct({ first_seq: ThreadSeq }),
        execute: ({ thread, after }) =>
          sql`SELECT first_seq FROM thread_compactions
              WHERE thread_id = ${thread} AND first_seq <= ${after} AND last_seq >= ${after}
              LIMIT 1`
      })

      const streamedSpan = SqlSchema.findOneOption({
        Request: TurnOfThread,
        Result: Schema.Struct({ first_seq: ThreadSeq, last_seq: ThreadSeq }),
        execute: ({ thread, turn }) =>
          sql`SELECT MIN(seq) AS first_seq, MAX(seq) AS last_seq FROM thread_events
              WHERE thread_id = ${thread} AND streamed_for_turn = ${turn}
              HAVING COUNT(*) > 0`
      })

      const earlierAppend = (command: CommandId | undefined) =>
        command === undefined ? Effect.succeedNone : seqOfCommand(command)

      const insertEvent = Effect.fnUntraced(function*(draft: NewThreadEvent, at: number) {
        const { last_seq: seq } = yield* nextSeq(draft.thread)
        const body = yield* encodeBody(draft.body)
        const storedBody = yield* decodeBody(body)

        yield* sql`INSERT INTO thread_events ${
          sql.insert({
            thread_id: draft.thread,
            seq,
            at,
            origin: draft.origin,
            kind: draft.kind,
            command_id: draft.command ?? null,
            streamed_for_turn: draft.streamedFor ?? null,
            body
          })
        }`

        return AppendOutcome.Appended({
          event: {
            thread: draft.thread,
            seq,
            at,
            origin: draft.origin,
            kind: draft.kind,
            command: Option.fromNullishOr(draft.command),
            body: storedBody
          }
        })
      })

      const appendOnce = Effect.fnUntraced(function*(draft: NewThreadEvent, at: number) {
        const earlier = yield* earlierAppend(draft.command)

        if (Option.isSome(earlier)) return AppendOutcome.Duplicate({ seq: earlier.value.seq })

        return yield* insertEvent(draft, at)
      })

      const announce = (outcome: AppendOutcome) =>
        AppendOutcome.$match(outcome, {
          Appended: ({ event }) => PubSub.publish(appended, event),
          Duplicate: () => Effect.void
        })

      const append = Effect.fn("ThreadEventLog.append")(
        function*(draft: NewThreadEvent) {
          const at = yield* Clock.currentTimeMillis
          const outcome = yield* sql.withTransaction(appendOnce(draft, at))

          yield* announce(outcome)

          return outcome
        },
        oneWriter.withPermits(1),
        Effect.mapError(logFailed)
      )

      const refuseCompactedCursor = Effect.fnUntraced(function*(cursor: typeof Cursor.Type) {
        const compaction = yield* compactionCovering(cursor).pipe(Effect.mapError(logFailed))

        if (Option.isSome(compaction)) return yield* new CursorExpired(cursor)
      })

      const storedThenLive = Effect.fnUntraced(function*(cursor: typeof Cursor.Type) {
        yield* refuseCompactedCursor(cursor)

        const live = yield* PubSub.subscribe(appended)
        const rows = yield* eventsAfter(cursor).pipe(Effect.mapError(logFailed))
        const stored = Array.map(rows, eventOfRow)
        const lastStored = Option.match(Array.last(stored), { onNone: () => cursor.after, onSome: (event) => event.seq })

        return Stream.concat(
          Stream.fromIterable(stored),
          Stream.fromSubscription(live).pipe(Stream.filter(isLaterEventOf({ thread: cursor.thread, after: lastStored })))
        )
      })

      const follow = (cursor: typeof Cursor.Type) => Stream.unwrap(storedThenLive(cursor))

      const compactSpan = Effect.fnUntraced(function*(turn: typeof TurnOfThread.Type) {
        const span = yield* streamedSpan(turn)

        if (Option.isNone(span)) return

        yield* sql`INSERT INTO thread_compactions ${
          sql.insert({ thread_id: turn.thread, first_seq: span.value.first_seq, last_seq: span.value.last_seq })
        }`
        yield* sql`DELETE FROM thread_events WHERE thread_id = ${turn.thread} AND streamed_for_turn = ${turn.turn}`
      })

      const compactTurn = Effect.fn("ThreadEventLog.compactTurn")(
        function*(turn: typeof TurnOfThread.Type) {
          yield* sql.withTransaction(compactSpan(turn))
        },
        oneWriter.withPermits(1),
        Effect.mapError(logFailed)
      )

      return ThreadEventLog.of({ append, follow, compactTurn })
    })
  )
}
