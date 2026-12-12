import { type Ids, MessagePart, type ThreadState } from "@chat-primitives/core/protocol"
import { Array, Option, Record, Schema } from "effect"

type McpAppPart = typeof MessagePart.McpAppPart.Type

export type AppContext = { readonly toolCallId: Ids.ToolCallId; readonly serverName: string; readonly content: ReadonlyArray<unknown> }

export type DeliveredContext = Record<Ids.ToolCallId, string>

const isAppPart = Schema.is(MessagePart.McpAppPart)

const appParts = (state: ThreadState.ThreadState): ReadonlyArray<McpAppPart> =>
  Array.flatMap(Record.values(state.conversation.messages), (entry) => Array.filter(entry.message.parts, isAppPart))

const find = (state: ThreadState.ThreadState, toolCallId: Ids.ToolCallId): Option.Option<McpAppPart> =>
  Array.findFirst(appParts(state), (part) => part.toolCallId === toolCallId)

const contextOf = (state: ThreadState.ThreadState, [toolCallId, content]: readonly [Ids.ToolCallId, ReadonlyArray<unknown>]): Option.Option<AppContext> =>
  Option.map(find(state, toolCallId), (part) => ({ toolCallId, serverName: part.serverName, content }))

const undelivered = (state: ThreadState.ThreadState, delivered: DeliveredContext): ReadonlyArray<AppContext> =>
  Array.getSomes(Array.map(
    Array.filter(Record.toEntries(state.apps.modelContext), ([toolCallId, content]) => delivered[toolCallId] !== JSON.stringify(content)),
    (entry) => contextOf(state, entry)
  ))

const deliveredWith = (delivered: DeliveredContext, contexts: ReadonlyArray<AppContext>): DeliveredContext => ({
  ...delivered,
  ...Record.fromEntries(Array.map(contexts, (context) => [context.toolCallId, JSON.stringify(context.content)] as const))
})

export const AppParts = { find, undelivered, deliveredWith }
