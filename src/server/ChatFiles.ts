import { Ids, MessagePart, ProtocolError, ThreadId } from "@chat-primitives/core/protocol"
import { createHash } from "node:crypto"
import { Array, Context, Effect, Layer, Number, Option, Schema } from "effect"
import { SqlClient, SqlSchema } from "effect/sql"
import { ThreadStorage } from "../thread/ThreadStorage.ts"

export const maxUploadBytes = 25 * 1024 * 1024

export const chunkSize = 256 * 1024

const FileRow = Schema.Struct({
  file_id: Ids.FileId,
  thread_id: ThreadId.ThreadId,
  name: Schema.String,
  media_type: Schema.String,
  size: Schema.Number,
  completed: Schema.Number
})

type FileRow = typeof FileRow.Type

const ChunkRow = Schema.Struct({ offset: Schema.Number, bytes: Schema.Uint8Array })

export type StoredFile = {
  readonly threadId: ThreadId.ThreadId
  readonly mediaType: string
  readonly bytes: Uint8Array
}

const rejected = (reason: ProtocolError.UploadRejected["reason"]) => new ProtocolError.UploadRejected({ reason })

const statements = Effect.gen(function*() {
  const sql = yield* SqlClient.SqlClient

  const fileOf = SqlSchema.findOneOption({
    Request: Ids.FileId,
    Result: FileRow,
    execute: (fileId) => sql`SELECT file_id, thread_id, name, media_type, size, completed FROM chat_files WHERE file_id = ${fileId}`
  })

  const chunksOf = SqlSchema.findAll({
    Request: Ids.FileId,
    Result: ChunkRow,
    execute: (fileId) => sql`SELECT offset, bytes FROM chat_file_chunks WHERE file_id = ${fileId} ORDER BY offset`
  })

  const insertFile = (row: Omit<FileRow, "completed">) =>
    sql`INSERT INTO chat_files ${sql.insert({ ...row, completed: 0 })} ON CONFLICT (file_id) DO NOTHING`

  const insertChunk = (chunk: { readonly fileId: Ids.FileId; readonly offset: number; readonly bytes: Uint8Array }) =>
    sql`INSERT INTO chat_file_chunks ${sql.insert({ file_id: chunk.fileId, offset: chunk.offset, bytes: chunk.bytes })}`

  const markCompleted = (fileId: Ids.FileId) => sql`UPDATE chat_files SET completed = 1 WHERE file_id = ${fileId}`

  return { fileOf, chunksOf, insertFile, insertChunk, markCompleted }
})

type Store = Effect.Success<typeof statements>

const joined = (chunks: ReadonlyArray<typeof ChunkRow.Type>): Uint8Array => Buffer.concat(Array.map(chunks, (chunk) => chunk.bytes))

const receivedOf = (chunks: ReadonlyArray<typeof ChunkRow.Type>) => Number.sumAll(Array.map(chunks, (chunk) => chunk.bytes.length))

const sha256Of = (bytes: Uint8Array) => createHash("sha256").update(bytes).digest("hex")

export class ChatFiles extends Context.Service<ChatFiles, {
  begin(upload: {
    readonly commandId: Ids.CommandId
    readonly threadId: ThreadId.ThreadId
    readonly name: string
    readonly mediaType: string
    readonly size: number
  }): Effect.Effect<{ readonly fileId: Ids.FileId; readonly chunkSize: number; readonly received: number }, ProtocolError.UploadRejected>
  chunk(chunk: { readonly fileId: Ids.FileId; readonly offset: number; readonly bytes: Uint8Array }): Effect.Effect<{ readonly received: number }, ProtocolError.UploadRejected>
  complete(completion: { readonly fileId: Ids.FileId; readonly sha256: string }): Effect.Effect<typeof MessagePart.FileRef.Type, ProtocolError.UploadRejected>
  read(fileId: Ids.FileId): Effect.Effect<StoredFile, ProtocolError.FileNotFound>
}>()("sth-pocket/assistant/server/ChatFiles") {
  static readonly layer = Layer.effect(
    ChatFiles,
    Effect.gen(function*() {
      const stores = yield* ThreadStorage.build(statements)

      const located = (fileId: Ids.FileId): Effect.Effect<Option.Option<{ readonly row: FileRow; readonly store: Store }>> =>
        Effect.orDie(Effect.gen(function*() {
          const durable = yield* stores.durable.fileOf(fileId)

          if (Option.isSome(durable)) return Option.some({ row: durable.value, store: stores.durable })

          return Option.map(yield* stores.volatile.fileOf(fileId), (row) => ({ row, store: stores.volatile }))
        }))

      const upload = (fileId: Ids.FileId) =>
        Effect.flatMap(located(fileId), Option.match({ onNone: () => Effect.fail(rejected("unknown-upload")), onSome: Effect.succeed }))

      const begin = Effect.fn("ChatFiles.begin")(function*(request: {
        readonly commandId: Ids.CommandId
        readonly threadId: ThreadId.ThreadId
        readonly name: string
        readonly mediaType: string
        readonly size: number
      }) {
        if (request.size > maxUploadBytes) return yield* rejected("too-large")

        const fileId = Ids.FileId.make(`file_${request.commandId}`)
        const store = ThreadStorage.storeOf(request.threadId, stores)

        yield* Effect.orDie(store.insertFile({ file_id: fileId, thread_id: request.threadId, name: request.name, media_type: request.mediaType, size: request.size }))

        const chunks = yield* Effect.orDie(store.chunksOf(fileId))

        return { fileId, chunkSize, received: receivedOf(chunks) }
      })

      const chunk = Effect.fn("ChatFiles.chunk")(function*(request: { readonly fileId: Ids.FileId; readonly offset: number; readonly bytes: Uint8Array }) {
        const { row, store } = yield* upload(request.fileId)
        const received = receivedOf(yield* Effect.orDie(store.chunksOf(request.fileId)))

        if (request.offset !== received) return yield* rejected("offset-mismatch")
        if (received + request.bytes.length > row.size) return yield* rejected("too-large")

        yield* Effect.orDie(store.insertChunk(request))

        return { received: received + request.bytes.length }
      })

      const complete = Effect.fn("ChatFiles.complete")(function*(request: { readonly fileId: Ids.FileId; readonly sha256: string }) {
        const { row, store } = yield* upload(request.fileId)
        const bytes = joined(yield* Effect.orDie(store.chunksOf(request.fileId)))

        if (sha256Of(bytes) !== request.sha256.toLowerCase()) return yield* rejected("checksum-mismatch")

        yield* Effect.orDie(store.markCompleted(request.fileId))

        return MessagePart.FileRef.make({ type: "file-ref", fileId: row.file_id, mediaType: row.media_type, name: row.name, size: bytes.length })
      })

      const read = Effect.fn("ChatFiles.read")(function*(fileId: Ids.FileId) {
        const found = Option.filter(yield* located(fileId), ({ row }) => row.completed === 1)

        if (Option.isNone(found)) return yield* new ProtocolError.FileNotFound({ fileId })

        const chunks = yield* Effect.orDie(found.value.store.chunksOf(fileId))

        return { threadId: found.value.row.thread_id, mediaType: found.value.row.media_type, bytes: joined(chunks) }
      })

      return ChatFiles.of({ begin, chunk, complete, read })
    })
  )
}
