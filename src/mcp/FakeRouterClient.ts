import { Apps } from "@chat-primitives/core/protocol"
import { Array, Context, Effect, HashMap, Layer, Option, Ref, type Schema } from "effect"
import { RouterClient, RouterClientError, type ToolDefinition } from "./RouterClient.ts"

type ToolCall = { readonly server: string; readonly name: string; readonly arguments: unknown }

const routedKey = (tool: { readonly server: string; readonly name: string }) => `${tool.server}/${tool.name}`

export class FakeRouterClient extends Context.Service<FakeRouterClient, {
  define(tool: { readonly server: string; readonly name: string }, definition: ToolDefinition): Effect.Effect<void>
  answer(tool: { readonly server: string; readonly name: string }, content: ReadonlyArray<Schema.Json>): Effect.Effect<void>
  readonly calls: Effect.Effect<ReadonlyArray<ToolCall>>
}>()("sth-pocket/assistant/mcp/FakeRouterClient") {
  static readonly layer = Layer.effectContext(Effect.gen(function*() {
    const definitions = yield* Ref.make(HashMap.empty<string, ToolDefinition>())
    const answers = yield* Ref.make(HashMap.empty<string, ReadonlyArray<Schema.Json>>())
    const calls = yield* Ref.make<ReadonlyArray<ToolCall>>([])

    const describe = Effect.fnUntraced(function*(tool: { readonly server: string; readonly name: string }) {
      const definition = HashMap.get(yield* Ref.get(definitions), routedKey(tool))

      if (Option.isNone(definition)) return yield* new RouterClientError({ operation: "describe_tool", cause: `unknown tool ${routedKey(tool)}` })

      return definition.value
    })

    const callTool = Effect.fnUntraced(function*(call: ToolCall) {
      yield* Ref.update(calls, Array.append(call))

      const known = yield* Ref.get(answers)

      return { content: Option.getOrElse(HashMap.get(known, routedKey(call)), () => []), isError: false }
    })

    return Context.make(RouterClient, RouterClient.of({
      describe,
      routerTools: Effect.succeed([]),
      callTool,
      readResource: (uri) => Effect.succeed(Apps.ResourceContents.make({ contents: [{ uri, mimeType: "text/html", text: "<p>app</p>" }] }))
    })).pipe(
      Context.add(FakeRouterClient, FakeRouterClient.of({
        define: (tool, definition) => Ref.update(definitions, HashMap.set(routedKey(tool), definition)),
        answer: (tool, content) => Ref.update(answers, HashMap.set(routedKey(tool), content)),
        calls: Ref.get(calls)
      }))
    )
  }))
}
