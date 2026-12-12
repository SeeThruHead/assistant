import { MessagePart } from "@chat-primitives/core/protocol"
import { createHash } from "node:crypto"
import { Array, Cache, Context, Effect, Layer, Option, Order, Predicate, Record, Schema } from "effect"
import { SqlClient, SqlSchema } from "effect/sql"
import { RouterClient, type RouterClientError, type ToolDefinition } from "../mcp/RouterClient.ts"
import { ToolIdentities } from "./ToolIdentities.ts"

export type CurrentDefinition = { readonly hash: string; readonly definition: ToolDefinition }

const DefinitionJson = Schema.fromJsonString(Schema.Struct({
  name: Schema.NonEmptyString,
  description: Schema.optionalKey(Schema.String),
  inputSchema: Schema.optionalKey(Schema.Json),
  annotations: Schema.optionalKey(Schema.Json)
}))

const encodeDefinition = Schema.encodeEffect(DefinitionJson)

const definitionFields = ["description", "inputSchema", "annotations"] as const

const fieldLabels: Record<(typeof definitionFields)[number], string> = {
  description: "description",
  inputSchema: "input schema",
  annotations: "annotations"
}

const isJsonArray = Schema.is(Schema.Array(Schema.Json))

const isJsonObject = Schema.is(Schema.Record(Schema.String, Schema.Json))

const canonicalEntry = (object: Readonly<Record<string, Schema.Json>>) => (key: string) =>
  `${JSON.stringify(key)}:${canonical(object[key] ?? null)}`

const canonical = (value: Schema.Json): string => {
  if (isJsonArray(value)) return `[${Array.join(Array.map(value, canonical), ",")}]`
  if (isJsonObject(value)) return `{${Array.join(Array.map(Array.sort(Object.keys(value), Order.String), canonicalEntry(value)), ",")}}`

  return JSON.stringify(value)
}

const hashOf = (definition: ToolDefinition) => createHash("sha256").update(canonical(definition)).digest("hex")

const changedFields = (previous: ToolDefinition, current: ToolDefinition) =>
  Array.filter(definitionFields, (field) => canonical(previous[field] ?? null) !== canonical(current[field] ?? null))

const describeChange = (previous: Option.Option<ToolDefinition>, current: ToolDefinition) =>
  Option.match(previous, {
    onNone: () => "The previous definition was not kept.",
    onSome: (kept) => {
      const fields = changedFields(kept, current)

      return Array.isArrayNonEmpty(fields)
        ? `Changed: ${Array.join(Array.map(fields, (field) => fieldLabels[field]), ", ")}.`
        : "The tool was renamed."
    }
  })

export const toolDefinitionsMigrations = {
  "0005_create_tool_definitions": Effect.gen(function*() {
    const sql = yield* SqlClient.SqlClient

    yield* sql`
      CREATE TABLE tool_definitions (
        definition_hash TEXT PRIMARY KEY,
        definition TEXT NOT NULL
      )
    `
  })
}

export class ToolDefinitions extends Context.Service<ToolDefinitions, {
  current(tool: MessagePart.ToolIdentity): Effect.Effect<CurrentDefinition>
  changeSince(previousHash: string, current: CurrentDefinition): Effect.Effect<{ readonly previousHash: string; readonly diff: string }>
}>()("sth-pocket/assistant/tools/ToolDefinitions") {
  static readonly layer = Layer.effect(
    ToolDefinitions,
    Effect.gen(function*() {
      const sql = yield* SqlClient.SqlClient
      const router = yield* RouterClient

      const storedDefinition = SqlSchema.findOneOption({
        Request: Schema.String,
        Result: Schema.Struct({ definition: DefinitionJson }),
        execute: (hash) => sql`SELECT definition FROM tool_definitions WHERE definition_hash = ${hash}`
      })

      const keep = Effect.fnUntraced(function*(current: CurrentDefinition) {
        const definition = yield* encodeDefinition(current.definition)

        yield* sql`INSERT INTO tool_definitions ${sql.insert({ definition_hash: current.hash, definition })}
                   ON CONFLICT (definition_hash) DO NOTHING`
      })

      const listed = Effect.fnUntraced(function*(tool: MessagePart.ToolIdentity) {
        const routerTools = yield* router.routerTools

        return Option.getOrElse(Array.findFirst(routerTools, (listed) => listed.name === tool.name), () => ({ name: tool.name }))
      })

      const definitionOf = (tool: MessagePart.ToolIdentity): Effect.Effect<ToolDefinition, RouterClientError> =>
        Option.match(Option.fromNullishOr(tool.via), {
          onSome: () => router.describe({ server: tool.server ?? "", name: tool.name }),
          onNone: () => (tool.server === "router" ? listed(tool) : Effect.succeed({ name: tool.name }))
        })

      const nameOnly = (tool: MessagePart.ToolIdentity) => (cause: RouterClientError) =>
        Effect.as(Effect.logWarning("Could not read a tool's definition; pinning its name only", { tool: tool.name, cause }), {
          name: tool.name
        })

      const lookup = Effect.fnUntraced(function*(tool: MessagePart.ToolIdentity) {
        const definition = yield* definitionOf(tool).pipe(Effect.catch(nameOnly(tool)))
        const current = { hash: hashOf(definition), definition }

        yield* keep(current).pipe(Effect.catch((cause) => Effect.logWarning("Could not keep a tool definition", cause)))

        return current
      })

      const cache = yield* Cache.make({
        lookup: (key: string) => Effect.flatMap(Effect.fromOption(ToolIdentities.fromKey(key)), lookup),
        capacity: 256,
        timeToLive: "1 minute"
      })

      const current = Effect.fn("ToolDefinitions.current")(function*(tool: MessagePart.ToolIdentity) {
        return yield* Cache.get(cache, ToolIdentities.keyOf(tool)).pipe(Effect.orDie)
      })

      const changeSince = Effect.fn("ToolDefinitions.changeSince")(function*(previousHash: string, now: CurrentDefinition) {
        const previous = yield* storedDefinition(previousHash).pipe(
          Effect.map(Option.map(({ definition }) => definition)),
          Effect.catch(() => Effect.succeed(Option.none<ToolDefinition>()))
        )

        return { previousHash, diff: describeChange(previous, now.definition) }
      })

      return ToolDefinitions.of({ current, changeSince })
    })
  )
}
