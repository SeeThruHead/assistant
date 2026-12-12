import { Actor, Ids, MessagePart, ThreadId } from "@chat-primitives/core/protocol"
import { Array, Clock, Context, Effect, Layer, Schema } from "effect"
import { SqlClient, SqlSchema } from "effect/sql"
import { ThreadStorage } from "../thread/ThreadStorage.ts"

export class PendingSteersError extends Schema.TaggedError<PendingSteersError>()("PendingSteersError", {
  cause: Schema.Defect()
}) {}

export const PendingSteer = Schema.Struct({
  id: Ids.ClientMessageId,
  parts: Schema.NonEmptyArray(MessagePart.UserPart),
  caller: Schema.Struct({ device: Schema.NullOr(Actor.Device), initiator: Actor.Initiator })
})

export type PendingSteer = typeof PendingSteer.Type

const SteerJson = Schema.fromJsonString(PendingSteer)

const encodeSteer = Schema.encodeEffect(SteerJson)

const steersFailed = (cause: unknown) => new PendingSteersError({ cause })

const statements = Effect.gen(function*() {
  const sql = yield* SqlClient.SqlClient

  const steersOf = SqlSchema.findAll({
    Request: ThreadId.ThreadId,
    Result: Schema.Struct({ steer: SteerJson }),
    execute: (threadId) => sql`SELECT steer FROM pending_steers WHERE thread_id = ${threadId} ORDER BY accepted_at, rowid`
  })

  const insert = (row: { readonly threadId: ThreadId.ThreadId; readonly messageId: Ids.MessageId; readonly at: number; readonly steer: string }) =>
    sql`INSERT INTO pending_steers ${sql.insert({ thread_id: row.threadId, message_id: row.messageId, accepted_at: row.at, steer: row.steer })}
        ON CONFLICT (thread_id, message_id) DO NOTHING`

  const remove = (threadId: ThreadId.ThreadId, messageIds: Array.NonEmptyReadonlyArray<Ids.MessageId>) =>
    sql`DELETE FROM pending_steers WHERE thread_id = ${threadId} AND message_id IN ${sql.in([...messageIds])}`

  const removeThread = (threadId: ThreadId.ThreadId) => sql`DELETE FROM pending_steers WHERE thread_id = ${threadId}`

  return { steersOf, insert, remove, removeThread }
})

export class PendingSteers extends Context.Service<PendingSteers, {
  accept(steer: PendingSteer & { readonly threadId: ThreadId.ThreadId }): Effect.Effect<void, PendingSteersError>
  of(threadId: ThreadId.ThreadId): Effect.Effect<ReadonlyArray<PendingSteer>, PendingSteersError>
  settle(threadId: ThreadId.ThreadId, messageIds: ReadonlyArray<Ids.MessageId>): Effect.Effect<void, PendingSteersError>
  forget(threadId: ThreadId.GhostThreadId): Effect.Effect<void, PendingSteersError>
}>()("sth-pocket/assistant/chat/PendingSteers") {
  static readonly layer = Layer.effect(
    PendingSteers,
    Effect.gen(function*() {
      const stores = yield* ThreadStorage.build(statements)

      const storeOf = (threadId: ThreadId.ThreadId) => ThreadStorage.storeOf(threadId, stores)

      const accept = Effect.fn("PendingSteers.accept")(
        function*(steer: PendingSteer & { readonly threadId: ThreadId.ThreadId }) {
          const at = yield* Clock.currentTimeMillis
          const encoded = yield* encodeSteer({ id: steer.id, parts: steer.parts, caller: steer.caller })

          yield* storeOf(steer.threadId).insert({ threadId: steer.threadId, messageId: steer.id, at, steer: encoded })
        },
        Effect.mapError(steersFailed)
      )

      const of = Effect.fn("PendingSteers.of")(
        function*(threadId: ThreadId.ThreadId) {
          const rows = yield* storeOf(threadId).steersOf(threadId)

          return Array.map(rows, ({ steer }) => steer)
        },
        Effect.mapError(steersFailed)
      )

      const settle = Effect.fn("PendingSteers.settle")(
        function*(threadId: ThreadId.ThreadId, messageIds: ReadonlyArray<Ids.MessageId>) {
          if (Array.isReadonlyArrayNonEmpty(messageIds)) yield* storeOf(threadId).remove(threadId, messageIds)
        },
        Effect.mapError(steersFailed)
      )

      const forget = Effect.fn("PendingSteers.forget")(
        function*(threadId: ThreadId.GhostThreadId) {
          yield* stores.volatile.removeThread(threadId)
        },
        Effect.mapError(steersFailed)
      )

      return PendingSteers.of({ accept, of, settle, forget })
    })
  )
}
