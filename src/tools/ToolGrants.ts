import { Grants, type Ids, MessagePart, ThreadId } from "@chat-primitives/core/protocol"
import { Array, Clock, Context, Effect, Layer, Match, Option, Schema } from "effect"
import { SqlClient, SqlSchema } from "effect/sql"
import { ToolIdentities } from "./ToolIdentities.ts"

export class ToolGrantsError extends Schema.TaggedError<ToolGrantsError>()("ToolGrantsError", {
  cause: Schema.Defect()
}) {}

const grantsFailed = (cause: unknown) => new ToolGrantsError({ cause })

const GrantJson = Schema.fromJsonString(Grants.Grant)

const encodeGrant = Schema.encodeEffect(GrantJson)

const GrantLookup = Schema.Struct({ toolKey: Schema.String, hash: Schema.String, threadId: ThreadId.ThreadId, now: Schema.Number })

const scopeThreadOf = (scope: typeof Grants.GrantScope.Type): string | null =>
  Match.valueTags(scope, {
    Thread: ({ threadId }) => threadId,
    Group: () => null,
    Account: () => null
  })

const sameScope = Schema.toEquivalence(Grants.GrantScope)

export const toolGrantsMigrations = {
  "0003_create_tool_grants": Effect.gen(function*() {
    const sql = yield* SqlClient.SqlClient

    yield* sql`
      CREATE TABLE tool_grants (
        grant_id TEXT PRIMARY KEY,
        tool_key TEXT NOT NULL,
        definition_hash TEXT NOT NULL,
        scope_kind TEXT NOT NULL,
        scope_thread_id TEXT,
        expires_at INTEGER,
        grant_json TEXT NOT NULL
      )
    `
    yield* sql`CREATE INDEX tool_grants_lookup ON tool_grants (tool_key, definition_hash)`
  })
}

export class ToolGrants extends Context.Service<ToolGrants, {
  grant(grant: typeof Grants.Grant.Type): Effect.Effect<void, ToolGrantsError>
  matching(call: {
    readonly tool: MessagePart.ToolIdentity
    readonly toolDefinitionHash: string
    readonly threadId: ThreadId.ThreadId
  }): Effect.Effect<Option.Option<typeof Grants.Grant.Type>, ToolGrantsError>
  forOtherDefinition(call: {
    readonly tool: MessagePart.ToolIdentity
    readonly toolDefinitionHash: string
    readonly threadId: ThreadId.ThreadId
  }): Effect.Effect<Option.Option<typeof Grants.Grant.Type>, ToolGrantsError>
  list(scope: typeof Grants.GrantScope.Type | undefined): Effect.Effect<ReadonlyArray<typeof Grants.Grant.Type>, ToolGrantsError>
  revoke(grantId: typeof Ids.GrantId.Type): Effect.Effect<boolean, ToolGrantsError>
}>()("sth-pocket/assistant/tools/ToolGrants") {
  static readonly layer = Layer.effect(
    ToolGrants,
    Effect.gen(function*() {
      const sql = yield* SqlClient.SqlClient

      const matchingRows = SqlSchema.findAll({
        Request: GrantLookup,
        Result: Schema.Struct({ grant_json: GrantJson }),
        execute: ({ toolKey, hash, threadId, now }) =>
          sql`SELECT grant_json FROM tool_grants
              WHERE tool_key = ${toolKey} AND definition_hash = ${hash}
                AND (scope_kind = 'Account' OR scope_thread_id = ${threadId})
                AND (expires_at IS NULL OR expires_at > ${now})`
      })

      const otherDefinitionRows = SqlSchema.findAll({
        Request: GrantLookup,
        Result: Schema.Struct({ grant_json: GrantJson }),
        execute: ({ toolKey, hash, threadId, now }) =>
          sql`SELECT grant_json FROM tool_grants
              WHERE tool_key = ${toolKey} AND definition_hash <> ${hash}
                AND (scope_kind = 'Account' OR scope_thread_id = ${threadId})
                AND (expires_at IS NULL OR expires_at > ${now})`
      })

      const lookupOf = Effect.fnUntraced(function*(call: { readonly tool: MessagePart.ToolIdentity; readonly toolDefinitionHash: string; readonly threadId: ThreadId.ThreadId }) {
        const now = yield* Clock.currentTimeMillis

        return { toolKey: ToolIdentities.keyOf(call.tool), hash: call.toolDefinitionHash, threadId: call.threadId, now }
      })

      const grant = Effect.fn("ToolGrants.grant")(
        function*(granted: typeof Grants.Grant.Type) {
          const grantJson = yield* encodeGrant(granted)

          yield* sql`INSERT INTO tool_grants ${
            sql.insert({
              grant_id: granted.grantId,
              tool_key: ToolIdentities.keyOf(granted.tool),
              definition_hash: granted.toolDefinitionHash,
              scope_kind: granted.scope._tag,
              scope_thread_id: scopeThreadOf(granted.scope),
              expires_at: granted.expiresAt === null ? null : granted.expiresAt.epochMilliseconds,
              grant_json: grantJson
            })
          }`
        },
        Effect.mapError(grantsFailed)
      )

      const matching = Effect.fn("ToolGrants.matching")(
        function*(call: { readonly tool: MessagePart.ToolIdentity; readonly toolDefinitionHash: string; readonly threadId: ThreadId.ThreadId }) {
          const rows = yield* matchingRows(yield* lookupOf(call))

          return Option.map(Array.head(rows), ({ grant_json }) => grant_json)
        },
        Effect.mapError(grantsFailed)
      )

      const forOtherDefinition = Effect.fn("ToolGrants.forOtherDefinition")(
        function*(call: { readonly tool: MessagePart.ToolIdentity; readonly toolDefinitionHash: string; readonly threadId: ThreadId.ThreadId }) {
          const rows = yield* otherDefinitionRows(yield* lookupOf(call))

          return Option.map(Array.head(rows), ({ grant_json }) => grant_json)
        },
        Effect.mapError(grantsFailed)
      )

      const allRows = SqlSchema.findAll({
        Request: Schema.Void,
        Result: Schema.Struct({ grant_json: GrantJson }),
        execute: () => sql`SELECT grant_json FROM tool_grants ORDER BY rowid`
      })

      const list = Effect.fn("ToolGrants.list")(
        function*(scope: typeof Grants.GrantScope.Type | undefined) {
          const rows = yield* allRows(undefined)
          const grants = Array.map(rows, ({ grant_json }) => grant_json)

          return scope === undefined ? grants : Array.filter(grants, (granted) => sameScope(granted.scope, scope))
        },
        Effect.mapError(grantsFailed)
      )

      const revoke = Effect.fn("ToolGrants.revoke")(
        function*(grantId: typeof Ids.GrantId.Type) {
          const removed = yield* sql<{ readonly grant_id: string }>`DELETE FROM tool_grants WHERE grant_id = ${grantId} RETURNING grant_id`

          return removed.length > 0
        },
        Effect.mapError(grantsFailed)
      )

      return ToolGrants.of({ grant, matching, forOtherDefinition, list, revoke })
    })
  )
}
