import { Array, Data, HashMap, Option, Predicate, Result, Schema } from "effect"
import { AnswerPart, ToolCallId } from "../answer/AnswerPart.ts"
import { SessionId } from "../conversation/Conversation.ts"
import { ShowView } from "./ShowView.ts"

export type AgentEvent = Data.TaggedEnum<{
  SessionStarted: { readonly sessionId: SessionId }
  Answered: { readonly part: AnswerPart }
}>

export const AgentEvent = Data.taggedEnum<AgentEvent>()

const topLevel = { parent_tool_use_id: Schema.Null }

const OtherBlock = Schema.Struct({ type: Schema.String })

const ToolUseBlock = Schema.Struct({
  type: Schema.Literal("tool_use"),
  id: ToolCallId,
  name: Schema.String,
  input: Schema.Unknown
})

const ToolResultBlock = Schema.Struct({
  type: Schema.Literal("tool_result"),
  tool_use_id: ToolCallId,
  is_error: Schema.optional(Schema.Boolean)
})

const RawMessage = Schema.Union([
  Schema.Struct({ type: Schema.Literal("system"), subtype: Schema.Literal("init"), session_id: SessionId }),
  Schema.Struct({
    type: Schema.Literal("stream_event"),
    ...topLevel,
    event: Schema.Struct({
      type: Schema.Literal("content_block_delta"),
      delta: Schema.Struct({ type: Schema.Literal("text_delta"), text: Schema.String })
    })
  }),
  Schema.Struct({
    type: Schema.Literal("assistant"),
    ...topLevel,
    message: Schema.Struct({ content: Schema.Array(Schema.Union([ToolUseBlock, OtherBlock])) })
  }),
  Schema.Struct({
    type: Schema.Literal("user"),
    ...topLevel,
    message: Schema.Struct({
      content: Schema.Union([Schema.String, Schema.Array(Schema.Union([ToolResultBlock, OtherBlock]))])
    })
  }),
  Schema.Struct({
    type: Schema.Literal("result"),
    is_error: Schema.Boolean,
    result: Schema.optional(Schema.String),
    errors: Schema.optional(Schema.Array(Schema.String))
  })
]).pipe(Schema.toTaggedUnion("type"))

type RawMessage = typeof RawMessage.Type

type ToolUse = typeof ToolUseBlock.Type

type ToolResult = typeof ToolResultBlock.Type

export type OpenToolCalls = HashMap.HashMap<ToolCallId, string>

const decodeRawMessage = Schema.decodeUnknownOption(RawMessage)

const isToolUse = Schema.is(ToolUseBlock)

const isToolResult = Schema.is(ToolResultBlock)

const firstLine = (text: string) => text.split("\n")[0]?.slice(0, 80) ?? ""

const BashInput = Schema.Struct({ command: Schema.String, description: Schema.optional(Schema.String) })

const FileInput = Schema.Struct({ file_path: Schema.String })

const RouterToolInput = Schema.Struct({ tool: Schema.String })

const RouterSearchInput = Schema.Struct({ query: Schema.String })

const summaryOf = (input: unknown) =>
  Option.firstSomeOf([
    Schema.decodeUnknownOption(BashInput)(input).pipe(Option.map((bash) => bash.description ?? bash.command)),
    Schema.decodeUnknownOption(FileInput)(input).pipe(Option.map((file) => file.file_path)),
    Schema.decodeUnknownOption(RouterToolInput)(input).pipe(Option.map((call) => call.tool)),
    Schema.decodeUnknownOption(RouterSearchInput)(input).pipe(Option.map((search) => search.query))
  ]).pipe(
    Option.map(firstLine),
    Option.getOrElse(() => "")
  )

const displayName = (name: string) => name.replace(/^mcp__([^_]+)__/, "$1 ").replace(/_1mcp_/, " ")

const showView = (calls: OpenToolCalls, use: ToolUse) =>
  Result.match(ShowView.decodeInput(use.input), {
    onSuccess: ({ view }) => [calls, [AnswerPart.cases.ViewShown.make({ view })]] as const,
    onFailure: () => startToolCall(calls, use)
  })

const startToolCall = (calls: OpenToolCalls, use: ToolUse) => {
  const name = displayName(use.name)

  return [
    HashMap.set(calls, use.id, name),
    [AnswerPart.cases.ToolCallStarted.make({ callId: use.id, name, summary: summaryOf(use.input) })]
  ] as const
}

const toolUsed = (calls: OpenToolCalls, use: ToolUse) =>
  use.name === ShowView.qualifiedToolName ? showView(calls, use) : startToolCall(calls, use)

const finishToolCall = (calls: OpenToolCalls, result: ToolResult) =>
  Option.match(HashMap.get(calls, result.tool_use_id), {
    onNone: () => [calls, []] as const,
    onSome: (name) =>
      [
        HashMap.remove(calls, result.tool_use_id),
        [AnswerPart.cases.ToolCallFinished.make({
          callId: result.tool_use_id,
          name,
          status: result.is_error === true ? "error" : "ok"
        })]
      ] as const
  })

const foldParts = <A>(
  calls: OpenToolCalls,
  items: ReadonlyArray<A>,
  step: (calls: OpenToolCalls, item: A) => readonly [OpenToolCalls, ReadonlyArray<AnswerPart>]
) =>
  Array.reduce(items, [calls, Array.empty<AnswerPart>()] as const, ([open, parts], item) => {
    const [next, more] = step(open, item)

    return [next, Array.appendAll(parts, more)] as const
  })

const answered = ([calls, parts]: readonly [OpenToolCalls, ReadonlyArray<AnswerPart>]) =>
  [calls, Array.map(parts, (part) => AgentEvent.Answered({ part }))] as const

const failureOf = (result: { readonly result?: string | undefined; readonly errors?: ReadonlyArray<string> | undefined }) =>
  Option.fromNullishOr(result.errors).pipe(
    Option.map(Array.join("; ")),
    Option.orElse(() => Option.fromNullishOr(result.result)),
    Option.getOrElse(() => "The agent stopped with an error.")
  )

const translate = (calls: OpenToolCalls, message: RawMessage): readonly [OpenToolCalls, ReadonlyArray<AgentEvent>] =>
  RawMessage.match(message, {
    system: (init) => [calls, [AgentEvent.SessionStarted({ sessionId: init.session_id })]] as const,
    stream_event: (event) =>
      [calls, [AgentEvent.Answered({ part: AnswerPart.cases.TextDelta.make({ text: event.event.delta.text }) })]] as const,
    assistant: (assistant) => answered(foldParts(calls, Array.filter(assistant.message.content, isToolUse), toolUsed)),
    user: (user) =>
      answered(foldParts(
        calls,
        Predicate.isString(user.message.content) ? [] : Array.filter(user.message.content, isToolResult),
        finishToolCall
      )),
    result: (result) =>
      result.is_error
        ? [calls, [AgentEvent.Answered({ part: AnswerPart.cases.Failed.make({ message: failureOf(result) }) })]] as const
        : [calls, []] as const
  })

export const SdkMessage = {
  noOpenToolCalls: (): OpenToolCalls => HashMap.empty(),

  toAgentEvents: (calls: OpenToolCalls, raw: unknown): readonly [OpenToolCalls, ReadonlyArray<AgentEvent>] =>
    Option.match(decodeRawMessage(raw), {
      onNone: () => [calls, []] as const,
      onSome: (message) => translate(calls, message)
    })
}
