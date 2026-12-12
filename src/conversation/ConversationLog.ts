import { Array, Clock, Context, Effect, Layer, Option, Schema } from "effect"
import { SqlClient, SqlSchema } from "effect/sql"
import { ConversationId, SessionId, Turn, TurnId } from "./Conversation.ts"
import { ConversationEvent, ConversationEventJson } from "./ConversationEvent.ts"
import { TurnHistory } from "./TurnHistory.ts"

export class ConversationLogError extends Schema.TaggedError<ConversationLogError>()("ConversationLogError", {
  cause: Schema.Defect()
}) {}

const turnIdOf = (event: ConversationEvent): string | null =>
  ConversationEvent.match(event, {
    TurnAsked: ({ turn }) => turn.id,
    SessionStarted: () => null,
    PartAnswered: ({ turnId }) => turnId,
    TurnEnded: ({ turnId }) => turnId
  })

const encodeEvent = Schema.encodeEffect(ConversationEventJson)

export const conversationLogMigrations = {
  "0001_create_events": Effect.gen(function*() {
    const sql = yield* SqlClient.SqlClient

    yield* sql`
      CREATE TABLE events (
        seq INTEGER PRIMARY KEY AUTOINCREMENT,
        conversation_id TEXT NOT NULL,
        turn_id TEXT,
        kind TEXT NOT NULL,
        at INTEGER NOT NULL,
        event TEXT NOT NULL
      )
    `
    yield* sql`CREATE INDEX events_by_turn ON events (turn_id, seq)`
    yield* sql`CREATE INDEX events_by_conversation ON events (conversation_id, kind, seq)`
  })
}

export class ConversationLog extends Context.Service<ConversationLog, {
  append(entry: {
    readonly conversation: ConversationId
    readonly event: ConversationEvent
  }): Effect.Effect<void, ConversationLogError>
  historyOf(turn: TurnId): Effect.Effect<TurnHistory, ConversationLogError>
  sessionOf(conversation: ConversationId): Effect.Effect<Option.Option<SessionId>, ConversationLogError>
  readonly unfinishedTurns: Effect.Effect<
    ReadonlyArray<{ readonly conversation: ConversationId; readonly turn: Turn }>,
    ConversationLogError
  >
}>()("sth-pocket/assistant/conversation/ConversationLog") {
  static readonly layer = Layer.effect(
    ConversationLog,
    Effect.gen(function*() {
      const sql = yield* SqlClient.SqlClient

      const eventsOfTurn = SqlSchema.findAll({
        Request: TurnId,
        Result: Schema.Struct({ event: ConversationEventJson }),
        execute: (turn) => sql`SELECT event FROM events WHERE turn_id = ${turn} ORDER BY seq`
      })

      const latestSession = SqlSchema.findAll({
        Request: ConversationId,
        Result: Schema.Struct({ event: Schema.fromJsonString(Schema.toCodecJson(ConversationEvent.cases.SessionStarted)) }),
        execute: (conversation) =>
          sql`SELECT event FROM events
              WHERE conversation_id = ${conversation} AND kind = 'SessionStarted'
              ORDER BY seq DESC LIMIT 1`
      })

      const unfinished = SqlSchema.findAll({
        Request: Schema.Void,
        Result: Schema.Struct({
          conversation_id: ConversationId,
          event: Schema.fromJsonString(Schema.toCodecJson(ConversationEvent.cases.TurnAsked))
        }),
        execute: () =>
          sql`SELECT asked.conversation_id, asked.event FROM events asked
              WHERE asked.kind = 'TurnAsked' AND NOT EXISTS (
                SELECT 1 FROM events later
                WHERE later.turn_id = asked.turn_id AND later.seq > asked.seq
                AND later.kind IN ('TurnAsked', 'TurnEnded')
              )
              ORDER BY asked.seq`
      })

      const append = Effect.fn("ConversationLog.append")(
        function*(entry: { readonly conversation: ConversationId; readonly event: ConversationEvent }) {
          const at = yield* Clock.currentTimeMillis
          const event = yield* encodeEvent(entry.event)

          yield* sql`INSERT INTO events ${
            sql.insert({
              conversation_id: entry.conversation,
              turn_id: turnIdOf(entry.event),
              kind: entry.event._tag,
              at,
              event
            })
          }`
        },
        Effect.mapError((cause) => new ConversationLogError({ cause }))
      )

      const historyOf = Effect.fn("ConversationLog.historyOf")(
        function*(turn: TurnId) {
          const rows = yield* eventsOfTurn(turn)

          return TurnHistory.of(Array.map(rows, (row) => row.event))
        },
        Effect.mapError((cause) => new ConversationLogError({ cause }))
      )

      const sessionOf = Effect.fn("ConversationLog.sessionOf")(
        function*(conversation: ConversationId) {
          const rows = yield* latestSession(conversation)

          return Option.map(Array.head(rows), (row) => row.event.sessionId)
        },
        Effect.mapError((cause) => new ConversationLogError({ cause }))
      )

      const unfinishedTurns = unfinished(undefined).pipe(
        Effect.map(Array.map((row) => ({ conversation: row.conversation_id, turn: row.event.turn }))),
        Effect.mapError((cause) => new ConversationLogError({ cause })),
        Effect.withSpan("ConversationLog.unfinishedTurns")
      )

      return ConversationLog.of({ append, historyOf, sessionOf, unfinishedTurns })
    })
  )
}
