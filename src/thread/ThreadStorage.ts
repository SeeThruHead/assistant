import { ThreadId } from "@chat-primitives/core/protocol"
import { SqliteClient, SqliteMigrator } from "@effect/sql-sqlite-bun"
import { Context, Effect, Layer } from "effect"
import { Migrator, SqlClient } from "effect/sql"

export const threadStorageMigrations = {
  "0002_create_thread_tables": Effect.gen(function*() {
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
        device TEXT,
        initiator TEXT NOT NULL,
        command_id TEXT,
        kind TEXT NOT NULL,
        preview_of TEXT,
        body TEXT NOT NULL,
        PRIMARY KEY (thread_id, seq)
      )
    `
    yield* sql`CREATE INDEX thread_events_previews ON thread_events (thread_id, preview_of)`
    yield* sql`CREATE INDEX thread_events_commands ON thread_events (command_id)`
    yield* sql`
      CREATE TABLE thread_commands (
        command_id TEXT PRIMARY KEY,
        thread_id TEXT NOT NULL,
        at INTEGER NOT NULL,
        reply TEXT NOT NULL
      )
    `
    yield* sql`
      CREATE TABLE message_anchors (
        thread_id TEXT NOT NULL,
        message_id TEXT NOT NULL,
        session_id TEXT NOT NULL,
        transcript_uuid TEXT NOT NULL,
        PRIMARY KEY (thread_id, message_id)
      )
    `
  }),
  "0004_create_pending_steers": Effect.gen(function*() {
    const sql = yield* SqlClient.SqlClient

    yield* sql`
      CREATE TABLE pending_steers (
        thread_id TEXT NOT NULL,
        message_id TEXT NOT NULL,
        accepted_at INTEGER NOT NULL,
        steer TEXT NOT NULL,
        PRIMARY KEY (thread_id, message_id)
      )
    `
  }),
  "0006_create_chat_files": Effect.gen(function*() {
    const sql = yield* SqlClient.SqlClient

    yield* sql`
      CREATE TABLE chat_files (
        file_id TEXT PRIMARY KEY,
        thread_id TEXT NOT NULL,
        name TEXT NOT NULL,
        media_type TEXT NOT NULL,
        size INTEGER NOT NULL,
        completed INTEGER NOT NULL DEFAULT 0
      )
    `
    yield* sql`
      CREATE TABLE chat_file_chunks (
        file_id TEXT NOT NULL,
        offset INTEGER NOT NULL,
        bytes BLOB NOT NULL,
        PRIMARY KEY (file_id, offset)
      )
    `
  })
}

const volatileDatabase = SqliteMigrator.layer({ loader: Migrator.fromRecord(threadStorageMigrations) }).pipe(
  Layer.provideMerge(SqliteClient.layer({ filename: ":memory:" }))
)

export class ThreadStorage extends Context.Service<ThreadStorage, {
  readonly durable: SqlClient.SqlClient
  readonly volatile: SqlClient.SqlClient
}>()("sth-pocket/assistant/thread/ThreadStorage") {
  static readonly layer = Layer.effect(
    ThreadStorage,
    Effect.gen(function*() {
      const durable = yield* SqlClient.SqlClient
      const volatileContext = yield* Layer.build(volatileDatabase)

      return ThreadStorage.of({ durable, volatile: Context.get(volatileContext, SqlClient.SqlClient) })
    })
  )

  static readonly storeOf = <A>(threadId: ThreadId.ThreadId, stores: { readonly durable: A; readonly volatile: A }): A =>
    ThreadId.kind(threadId) === "ghost" ? stores.volatile : stores.durable

  static readonly build = <A, E>(
    statements: Effect.Effect<A, E, SqlClient.SqlClient>
  ): Effect.Effect<{ readonly durable: A; readonly volatile: A }, E, ThreadStorage> =>
    Effect.gen(function*() {
      const storage = yield* ThreadStorage
      const durable = yield* Effect.provideService(statements, SqlClient.SqlClient, storage.durable)
      const volatile = yield* Effect.provideService(statements, SqlClient.SqlClient, storage.volatile)

      return { durable, volatile }
    })
}
