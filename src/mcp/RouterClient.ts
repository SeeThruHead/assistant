import { Apps } from "@chat-primitives/core/protocol"
import { Client } from "@modelcontextprotocol/sdk/client/index.js"
import { StreamableHTTPClientTransport } from "@modelcontextprotocol/sdk/client/streamableHttp.js"
import { Context, Effect, Layer, Option, Redacted, Schema, SynchronizedRef } from "effect"
import { AssistantConfig } from "../config/AssistantConfig.ts"

export class RouterClientError extends Schema.TaggedError<RouterClientError>()("RouterClientError", {
  operation: Schema.String,
  cause: Schema.Defect()
}) {}

export const ToolDefinition = Schema.Struct({
  name: Schema.NonEmptyString,
  description: Schema.optionalKey(Schema.String),
  inputSchema: Schema.optionalKey(Schema.Json),
  annotations: Schema.optionalKey(Schema.Json)
})

export type ToolDefinition = typeof ToolDefinition.Type

const TextContent = Schema.Struct({ type: Schema.Literal("text"), text: Schema.String })

const DescribedTool = Schema.fromJsonString(Schema.Struct({
  tool: Schema.String,
  description: Schema.optionalKey(Schema.String),
  inputSchema: Schema.optionalKey(Schema.Json),
  annotations: Schema.optionalKey(Schema.Json)
}))

const ToolList = Schema.Struct({ tools: Schema.Array(ToolDefinition) })

const ToolResult = Schema.Struct({
  content: Schema.Array(Schema.Json),
  isError: Schema.optionalKey(Schema.Boolean)
})

const decodeText = Schema.decodeUnknownEffect(Schema.Struct({ content: Schema.Tuple([TextContent]) }))

const decodeDescribed = Schema.decodeUnknownEffect(DescribedTool)

const decodeToolList = Schema.decodeUnknownEffect(ToolList)

const decodeToolResult = Schema.decodeUnknownEffect(ToolResult)

const decodeResource = Schema.decodeUnknownEffect(Apps.ResourceContents)

const failed = (operation: string) => (cause: unknown) => new RouterClientError({ operation, cause })

export class RouterClient extends Context.Service<RouterClient, {
  describe(tool: { readonly server: string; readonly name: string }): Effect.Effect<ToolDefinition, RouterClientError>
  readonly routerTools: Effect.Effect<ReadonlyArray<ToolDefinition>, RouterClientError>
  callTool(call: { readonly server: string; readonly name: string; readonly arguments: unknown }): Effect.Effect<
    { readonly content: ReadonlyArray<Schema.Json>; readonly isError: boolean },
    RouterClientError
  >
  readResource(uri: string): Effect.Effect<typeof Apps.ResourceContents.Type, RouterClientError>
}>()("sth-pocket/assistant/mcp/RouterClient") {
  static readonly layer = Layer.effect(
    RouterClient,
    Effect.gen(function*() {
      const config = yield* AssistantConfig
      const connection = yield* SynchronizedRef.make(Option.none<Client>())

      const connect = Effect.tryPromise({
        try: async () => {
          const client = new Client({ name: "assistant", version: "1.0.0" })
          const transport = new StreamableHTTPClientTransport(new URL(config.router.url), {
            requestInit: { headers: { Authorization: `Bearer ${Redacted.value(config.router.token)}` } }
          })

          await client.connect(transport)

          return client
        },
        catch: failed("connect")
      })

      const connected = SynchronizedRef.modifyEffect(connection, (current) =>
        Option.match(current, {
          onSome: (client) => Effect.succeed([client, current] as const),
          onNone: () => Effect.map(connect, (client) => [client, Option.some(client)] as const)
        }))

      const forgetConnection = SynchronizedRef.set(connection, Option.none())

      const request = <A>(operation: string, send: (client: Client) => Promise<A>) =>
        Effect.gen(function*() {
          const client = yield* connected

          return yield* Effect.tryPromise({ try: () => send(client), catch: failed(operation) })
        }).pipe(Effect.tapError(() => forgetConnection), Effect.retry({ times: 1 }))

      yield* Effect.addFinalizer(() =>
        Effect.flatMap(SynchronizedRef.get(connection), Option.match({
          onNone: () => Effect.void,
          onSome: (client) => Effect.ignore(Effect.tryPromise(() => client.close()))
        })))

      const routerCall = (operation: string, args: Record<string, unknown>) =>
        request(operation, (client) => client.callTool({ name: operation, arguments: args }))

      const describe = Effect.fn("RouterClient.describe")(
        function*(tool: { readonly server: string; readonly name: string }) {
          const raw = yield* routerCall("describe_tool", { tool: `${tool.server}/${tool.name}` })
          const { content: [text] } = yield* decodeText(raw)
          const described = yield* decodeDescribed(text.text)

          return {
            name: tool.name,
            ...(described.description === undefined ? {} : { description: described.description }),
            ...(described.inputSchema === undefined ? {} : { inputSchema: described.inputSchema }),
            ...(described.annotations === undefined ? {} : { annotations: described.annotations })
          }
        },
        Effect.mapError(failed("describe_tool"))
      )

      const routerTools = request("tools/list", (client) => client.listTools()).pipe(
        Effect.flatMap(decodeToolList),
        Effect.map(({ tools }) => tools),
        Effect.mapError(failed("tools/list")),
        Effect.withSpan("RouterClient.routerTools")
      )

      const callTool = Effect.fn("RouterClient.callTool")(
        function*(call: { readonly server: string; readonly name: string; readonly arguments: unknown }) {
          const raw = yield* routerCall("call_tool", { tool: `${call.server}/${call.name}`, arguments: call.arguments })
          const result = yield* decodeToolResult(raw)

          return { content: result.content, isError: result.isError ?? false }
        },
        Effect.mapError(failed("call_tool"))
      )

      const readResource = Effect.fn("RouterClient.readResource")(
        function*(uri: string) {
          const raw = yield* request("resources/read", (client) => client.readResource({ uri }))

          return yield* decodeResource(raw)
        },
        Effect.mapError(failed("resources/read"))
      )

      return RouterClient.of({ describe, routerTools, callTool, readResource })
    })
  )
}
