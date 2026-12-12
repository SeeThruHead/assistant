import type { Options } from "@anthropic-ai/claude-agent-sdk"
import { type Context, Redacted } from "effect"
import type { AssistantConfig } from "../config/AssistantConfig.ts"
import { ShowView } from "./ShowView.ts"
import { systemPrompt } from "./systemPrompt.ts"

const codeModeTools = ["Bash", "Read", "Write", "Edit", "Glob", "Grep"]

const routerLookups = ["mcp__router__search_tools", "mcp__router__describe_tool"]

export const AgentOptions = {
  of: (config: Context.Service.Shape<typeof AssistantConfig>): Options => ({
    model: config.model,
    systemPrompt,
    cwd: config.workDirectory,
    settingSources: [],
    strictMcpConfig: true,
    includePartialMessages: true,
    tools: codeModeTools,
    allowedTools: [...codeModeTools, ...routerLookups, `mcp__${ShowView.serverName}`],
    permissionMode: "default",
    sandbox: { enabled: true, autoAllowBashIfSandboxed: true },
    mcpServersDelivery: "initialize",
    mcpServers: {
      router: {
        type: "http",
        url: config.router.url,
        headers: { Authorization: `Bearer ${Redacted.value(config.router.token)}` }
      },
      [ShowView.serverName]: ShowView.server()
    }
  })
}
