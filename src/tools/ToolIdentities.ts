import { MessagePart } from "@chat-primitives/core/protocol"
import { Option, Record, Schema } from "effect"
import { ShowView } from "../agent/ShowView.ts"

const routerCall = { server: "router", name: "call_tool" } as const

const RouterCallInput = Schema.Struct({
  tool: Schema.String.check(Schema.isPattern(/^[^/]+\/[^/]+$/))
})

const decodeRouterCall = Schema.decodeUnknownOption(RouterCallInput)

const McpToolName = /^mcp__(.+?)__(.+)$/

const builtInPresentations: Record<string, typeof MessagePart.Presentation.Type> = {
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

const presentationOf = (name: string): typeof MessagePart.Presentation.Type =>
  name === ShowView.qualifiedToolName ? "app" : Option.getOrElse(Record.get(builtInPresentations, name), () => "generic")

const routedIdentity = (input: unknown): Option.Option<MessagePart.ToolIdentity> =>
  Option.map(decodeRouterCall(input), ({ tool }) => {
    const [server = "", name = ""] = tool.split("/")

    return { name, server, via: routerCall, presentation: "generic" }
  })

const mcpIdentity = (toolName: string): Option.Option<MessagePart.ToolIdentity> =>
  Option.flatMap(Option.fromNullishOr(McpToolName.exec(toolName)), ([, server, name]) =>
    server === undefined || name === undefined
      ? Option.none()
      : Option.some({ name, server, presentation: presentationOf(toolName) }))

const of = (toolName: string, input: unknown): MessagePart.ToolIdentity => {
  if (toolName === `mcp__${routerCall.server}__${routerCall.name}`) {
    return Option.getOrElse(routedIdentity(input), () => ({ name: routerCall.name, server: routerCall.server, presentation: "generic" as const }))
  }

  return Option.getOrElse(mcpIdentity(toolName), () => ({ name: toolName, presentation: presentationOf(toolName) }))
}

const keyOf = (tool: MessagePart.ToolIdentity) => [tool.via?.server ?? "", tool.via?.name ?? "", tool.server ?? "", tool.name].join("|")

const ToolKey = Schema.TemplateLiteralParser([Schema.String, "|", Schema.String, "|", Schema.String, "|", Schema.NonEmptyString])

const decodeKey = Schema.decodeUnknownOption(ToolKey)

const identityOfKey = ([viaServer, , viaName, , server, , name]: typeof ToolKey.Type): MessagePart.ToolIdentity => ({
  name,
  ...(server === "" ? {} : { server }),
  ...(viaServer === "" || viaName === "" ? {} : { via: { server: viaServer, name: viaName } }),
  presentation: presentationOf(server === "" ? name : `mcp__${server}__${name}`)
})

const fromKey = (key: string): Option.Option<MessagePart.ToolIdentity> => Option.map(decodeKey(key), identityOfKey)

export const ToolIdentities = { of, keyOf, fromKey }
