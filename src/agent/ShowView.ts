import { createSdkMcpServer, tool } from "@anthropic-ai/claude-agent-sdk"
import { Result, Schema } from "effect"
import { z } from "zod"
import { ViewTree } from "@sth-pocket/protocol"

const viewJsonSchema = Schema.toJsonSchemaDocument(ViewTree.View)

export const ShowViewInput = Schema.Struct({ view: Schema.toCodecJson(ViewTree.View) })

const decodeInput = Schema.decodeUnknownResult(ShowViewInput)

const zodView = z.fromJSONSchema({ ...viewJsonSchema.schema, $defs: viewJsonSchema.definitions })

const serverName = "pocket"

const toolName = "show_view"

export const ShowView = {
  serverName,

  qualifiedToolName: `mcp__${serverName}__${toolName}`,

  decodeInput,

  server: () =>
    createSdkMcpServer({
      name: serverName,
      version: "0.1.0",
      alwaysLoad: true,
      tools: [
        tool(
          toolName,
          [
            "Show Shane a view on his phone instead of (or as well as) plain text.",
            "Use it whenever an answer has structure: numbers to compare, a list of places, a schedule, a chart, choices.",
            "The view is `{ schemaVersion: 1, root }`. The root is usually a `stack` whose children are `heading`, `text`,",
            "`markdown`, `chip`, `keyValue`, `image`, `button`, `placeCard`, `placeList`, `map`, `followUps` or `chart` nodes,",
            "each tagged by `_tag`. Every node has an `id` unique within the view (short, stable, like `left-to-spend`)",
            "and a short `fallback` text for screens that cannot draw it.",
            "A button's `reply` action sends its value back to you as Shane's reply; `followUps` are short replies he can tap",
            "to send as his next message. Keep spoken commentary out of the view."
          ].join(" "),
          { view: zodView },
          (input) =>
            Promise.resolve(Result.match(decodeInput(input), {
              onSuccess: () => ({ content: [{ type: "text" as const, text: "Shown to Shane." }] }),
              onFailure: (issue) => ({
                isError: true,
                content: [{ type: "text" as const, text: `That view does not match the schema: ${issue.message}` }]
              })
            }))
        )
      ]
    })
}
