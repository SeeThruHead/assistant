import { Ids, ThreadId } from "@chat-primitives/core/protocol"
import { Context, Effect, Layer, Option, Schema } from "effect"
import { SqlClient, SqlSchema } from "effect/sql"
import { SessionId } from "../conversation/Conversation.ts"
import { type Anchor, TranscriptUuid } from "./Thread.ts"
import { ThreadStorage } from "./ThreadStorage.ts"

export class MessageAnchorsError extends Schema.TaggedError<MessageAnchorsError>()("MessageAnchorsError", {
  cause: Schema.Defect()
}) {}

const anchorsFailed = (cause: unknown) => new MessageAnchorsError({ cause })

const MessageOfThread = Schema.Struct({ threadId: ThreadId.ThreadId, messageId: Ids.MessageId })

const statements = Effect.gen(function*() {
  const sql = yield* SqlClient.SqlClient

  const anchorRow = SqlSchema.findOneOption({
    Request: MessageOfThread,
    Result: Schema.Struct({ session_id: SessionId, transcript_uuid: TranscriptUuid }),
    execute: ({ threadId, messageId }) =>
      sql`SELECT session_id, transcript_uuid FROM message_anchors
          WHERE thread_id = ${threadId} AND message_id = ${messageId}`
  })

  const upsert = (anchored: { readonly threadId: ThreadId.ThreadId; readonly messageId: Ids.MessageId; readonly anchor: Anchor }) =>
    sql`INSERT INTO message_anchors ${
      sql.insert({
        thread_id: anchored.threadId,
        message_id: anchored.messageId,
        session_id: anchored.anchor.session,
        transcript_uuid: anchored.anchor.entry
      })
    } ON CONFLICT (thread_id, message_id) DO UPDATE SET
        session_id = excluded.session_id,
        transcript_uuid = excluded.transcript_uuid`

  const deleteThread = (threadId: ThreadId.ThreadId) => sql`DELETE FROM message_anchors WHERE thread_id = ${threadId}`

  return { withTransaction: sql.withTransaction, anchorRow, upsert, deleteThread }
})

export class MessageAnchors extends Context.Service<MessageAnchors, {
  record(anchored: {
    readonly threadId: ThreadId.ThreadId
    readonly messageIds: ReadonlyArray<Ids.MessageId>
    readonly anchor: Anchor
  }): Effect.Effect<void, MessageAnchorsError>
  anchorOf(message: { readonly threadId: ThreadId.ThreadId; readonly messageId: Ids.MessageId }): Effect.Effect<
    Option.Option<Anchor>,
    MessageAnchorsError
  >
  forget(threadId: ThreadId.GhostThreadId): Effect.Effect<void, MessageAnchorsError>
}>()("sth-pocket/assistant/thread/MessageAnchors") {
  static readonly layer = Layer.effect(
    MessageAnchors,
    Effect.gen(function*() {
      const stores = yield* ThreadStorage.build(statements)

      const storeOf = (threadId: ThreadId.ThreadId) => ThreadStorage.storeOf(threadId, stores)

      const record = Effect.fn("MessageAnchors.record")(
        function*(anchored: { readonly threadId: ThreadId.ThreadId; readonly messageIds: ReadonlyArray<Ids.MessageId>; readonly anchor: Anchor }) {
          const store = storeOf(anchored.threadId)

          yield* store.withTransaction(Effect.forEach(
            anchored.messageIds,
            (messageId) => store.upsert({ threadId: anchored.threadId, messageId, anchor: anchored.anchor }),
            { discard: true }
          ))
        },
        Effect.mapError(anchorsFailed)
      )

      const anchorOf = Effect.fn("MessageAnchors.anchorOf")(
        function*(message: typeof MessageOfThread.Type) {
          const row = yield* storeOf(message.threadId).anchorRow(message)

          return Option.map(row, ({ session_id, transcript_uuid }) => ({ session: session_id, entry: transcript_uuid }))
        },
        Effect.mapError(anchorsFailed)
      )

      const forget = Effect.fn("MessageAnchors.forget")(
        function*(threadId: ThreadId.GhostThreadId) {
          yield* stores.volatile.deleteThread(threadId)
        },
        Effect.mapError(anchorsFailed)
      )

      return MessageAnchors.of({ record, anchorOf, forget })
    })
  )
}
