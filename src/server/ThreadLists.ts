import { Ids, ProtocolError, ThreadId, ThreadList } from "@chat-primitives/core/protocol"
import { Array, Context, Effect, Layer, Option, Ref, Schema, Stream } from "effect"
import { SqlClient, SqlSchema } from "effect/sql"
import { ThreadEventLog } from "../thread/ThreadEventLog.ts"
import { emptyListState, ListState, ThreadSummaries } from "./ThreadSummaries.ts"

export const threadListsMigrations = {
  "0007_create_thread_list_state": Effect.gen(function*() {
    const sql = yield* SqlClient.SqlClient

    yield* sql`
      CREATE TABLE thread_list_state (
        thread_id TEXT PRIMARY KEY,
        state TEXT NOT NULL
      )
    `
  })
}

const ListStateJson = Schema.fromJsonString(ListState)

const encodeListState = Schema.encodeEffect(ListStateJson)

const isPersistent = Schema.is(ThreadId.PersistentThreadId)

type ListItem = typeof ThreadList.ThreadListItem.Type

const [Upserted, Removed] = ThreadList.ThreadListItem.members

export class ThreadLists extends Context.Service<ThreadLists, {
  act(command: { readonly threadId: ThreadId.PersistentThreadId; readonly action: typeof ThreadList.ListAction.Type }): Effect.Effect<void, ProtocolError.ThreadNotFound>
  markRead(command: { readonly threadId: ThreadId.PersistentThreadId; readonly through: Ids.Sequence | null }): Effect.Effect<void, ProtocolError.ThreadNotFound>
  list(filter: typeof ThreadList.ListFilter.Type): Stream.Stream<ListItem>
}>()("sth-pocket/assistant/server/ThreadLists") {
  static readonly layer = Layer.effect(
    ThreadLists,
    Effect.gen(function*() {
      const sql = yield* SqlClient.SqlClient
      const log = yield* ThreadEventLog
      const cursor = yield* Ref.make(0)

      const storedState = SqlSchema.findOneOption({
        Request: ThreadId.PersistentThreadId,
        Result: Schema.Struct({ state: ListStateJson }),
        execute: (threadId) => sql`SELECT state FROM thread_list_state WHERE thread_id = ${threadId}`
      })

      const listStateOf = (threadId: ThreadId.PersistentThreadId) =>
        Effect.orDie(Effect.map(storedState(threadId), Option.match({ onNone: () => emptyListState, onSome: (row) => row.state })))

      const listedThread = Effect.fnUntraced(function*(threadId: ThreadId.PersistentThreadId) {
        const state = yield* Effect.orDie(log.snapshot(threadId))

        if (!ThreadSummaries.isListed(state)) return yield* new ProtocolError.ThreadNotFound({ threadId })

        return state
      })

      const save = Effect.fnUntraced(function*(threadId: ThreadId.PersistentThreadId, update: (list: ListState) => ListState) {
        yield* listedThread(threadId)

        const encoded = yield* Effect.orDie(encodeListState(update(yield* listStateOf(threadId))))

        yield* Effect.orDie(sql`INSERT INTO thread_list_state ${sql.insert({ thread_id: threadId, state: encoded })}
          ON CONFLICT (thread_id) DO UPDATE SET state = excluded.state`)
      })

      const nextCursor = Effect.map(Ref.updateAndGet(cursor, (n) => n + 1), (n) => Ids.ListCursor.make(`list_${n}`))

      const itemOf = Effect.fnUntraced(function*(threadId: ThreadId.PersistentThreadId, filter: typeof ThreadList.ListFilter.Type) {
        const state = yield* Effect.orDie(log.snapshot(threadId))
        const at = yield* nextCursor

        if (!ThreadSummaries.isListed(state)) return Option.some<ListItem>(Removed.make({ cursor: at, threadId }))

        const summary = ThreadSummaries.summaryOf(threadId, state, yield* listStateOf(threadId))

        return ThreadSummaries.matches(filter, summary) ? Option.some<ListItem>(Upserted.make({ cursor: at, summary })) : Option.none()
      })

      const listedNow = Effect.map(Effect.orDie(log.durableThreads), Array.filter(isPersistent))

      const act = Effect.fn("ThreadLists.act")(function*(command: { readonly threadId: ThreadId.PersistentThreadId; readonly action: typeof ThreadList.ListAction.Type }) {
        yield* save(command.threadId, (list) => ThreadSummaries.withAction(list, command.action))
      })

      const markRead = Effect.fn("ThreadLists.markRead")(function*(command: { readonly threadId: ThreadId.PersistentThreadId; readonly through: Ids.Sequence | null }) {
        yield* save(command.threadId, (list) => ({ ...list, readThrough: command.through }))
      })

      const list = (filter: typeof ThreadList.ListFilter.Type) =>
        Stream.concat(
          Stream.fromIterableEffect(listedNow),
          log.changedThreads.pipe(Stream.filter(isPersistent))
        ).pipe(
          Stream.mapEffect((threadId) => itemOf(threadId, filter)),
          Stream.flatMap((item) => Stream.fromIterable(Option.toArray(item)))
        )

      return ThreadLists.of({ act, markRead, list })
    })
  )
}
