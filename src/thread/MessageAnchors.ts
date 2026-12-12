import { Context, Effect, Layer, Option, Schema } from "effect"
import { SqlClient, SqlSchema } from "effect/sql"
import { SessionId } from "../conversation/Conversation.ts"
import { type Anchor, MessageId, type ThreadId, TranscriptUuid } from "./Thread.ts"

export class MessageAnchorsError extends Schema.TaggedError<MessageAnchorsError>()("MessageAnchorsError", {
  cause: Schema.Defect()
}) {}

const anchorsFailed = (cause: unknown) => new MessageAnchorsError({ cause })

export const messageAnchorsMigrations = {
  "0003_create_message_anchors": Effect.gen(function*() {
    const sql = yield* SqlClient.SqlClient

    yield* sql`
      CREATE TABLE message_anchors (
        message_id TEXT PRIMARY KEY,
        thread_id TEXT NOT NULL,
        session_id TEXT NOT NULL,
        transcript_uuid TEXT NOT NULL
      )
    `
  })
}

export class MessageAnchors extends Context.Service<MessageAnchors, {
  record(anchored: {
    readonly message: MessageId
    readonly thread: ThreadId
    readonly anchor: Anchor
  }): Effect.Effect<void, MessageAnchorsError>
  anchorOf(message: MessageId): Effect.Effect<Option.Option<Anchor>, MessageAnchorsError>
}>()("sth-pocket/assistant/thread/MessageAnchors") {
  static readonly layer = Layer.effect(
    MessageAnchors,
    Effect.gen(function*() {
      const sql = yield* SqlClient.SqlClient

      const anchorRow = SqlSchema.findOneOption({
        Request: MessageId,
        Result: Schema.Struct({ session_id: SessionId, transcript_uuid: TranscriptUuid }),
        execute: (message) =>
          sql`SELECT session_id, transcript_uuid FROM message_anchors WHERE message_id = ${message}`
      })

      const record = Effect.fn("MessageAnchors.record")(
        function*(anchored: { readonly message: MessageId; readonly thread: ThreadId; readonly anchor: Anchor }) {
          yield* sql`INSERT INTO message_anchors ${
            sql.insert({
              message_id: anchored.message,
              thread_id: anchored.thread,
              session_id: anchored.anchor.session,
              transcript_uuid: anchored.anchor.entry
            })
          } ON CONFLICT (message_id) DO UPDATE SET
              session_id = excluded.session_id,
              transcript_uuid = excluded.transcript_uuid`
        },
        Effect.mapError(anchorsFailed)
      )

      const anchorOf = Effect.fn("MessageAnchors.anchorOf")(
        function*(message: MessageId) {
          const row = yield* anchorRow(message)

          return Option.map(row, ({ session_id, transcript_uuid }) => ({ session: session_id, entry: transcript_uuid }))
        },
        Effect.mapError(anchorsFailed)
      )

      return MessageAnchors.of({ record, anchorOf })
    })
  )
}
