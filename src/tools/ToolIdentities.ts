import { createHash } from "node:crypto"
import { Option, Record, Schema } from "effect"
import { ShowView } from "../agent/ShowView.ts"
import type { Presentation, ToolIdentity } from "../protocol/ChatProtocol.ts"

const routerCall = { server: "router", name: "call_tool" } as const

const RouterCallInput = Schema.Struct({
  tool: Schema.String.check(Schema.isPattern(/^[^/]+\/[^/]+$/))
})

const decodeRouterCall = Schema.decodeUnknownOption(RouterCallInput)

const McpToolName = /^mcp__(.+?)__(.+)$/

const builtInPresentations: Record<string, Presentation> = {
  Bash: "shell",
  Edit: "edit",
  Write: "edit",
  MultiEdit: "edit",
  NotebookEdit: "edit",
  Read: "read",
  Glob: "search",
  Grep: "search",
  WebSearch: "search",
  WebFetch: "fetch",
  Task: "agent",
  Agent: "agent"
}

const presentationOf = (name: string): Presentation =>
  name === ShowView.qualifiedToolName ? "app" : Option.getOrElse(Record.get(builtInPresentations, name), () => "generic")

const routedIdentity = (input: unknown): Option.Option<ToolIdentity> =>
  Option.map(decodeRouterCall(input), ({ tool }) => {
    const [server = "", name = ""] = tool.split("/")

    return { name, server, via: routerCall, presentation: "generic" }
  })

const mcpIdentity = (toolName: string): Option.Option<ToolIdentity> =>
  Option.flatMap(Option.fromNullishOr(McpToolName.exec(toolName)), ([, server, name]) =>
    server === undefined || name === undefined
      ? Option.none()
      : Option.some({ name, server, presentation: presentationOf(toolName) }))

const of = (toolName: string, input: unknown): ToolIdentity => {
  if (toolName === `mcp__${routerCall.server}__${routerCall.name}`) {
    return Option.getOrElse(routedIdentity(input), () => ({ name: routerCall.name, server: routerCall.server, presentation: "generic" as const }))
  }

  return Option.getOrElse(mcpIdentity(toolName), () => ({ name: toolName, presentation: presentationOf(toolName) }))
}

const keyOf = (tool: ToolIdentity) => [tool.via?.server ?? "", tool.via?.name ?? "", tool.server ?? "", tool.name].join("|")

const definitionHash = (tool: ToolIdentity) => createHash("sha256").update(keyOf(tool)).digest("hex")

export const ToolIdentities = { of, keyOf, definitionHash }
