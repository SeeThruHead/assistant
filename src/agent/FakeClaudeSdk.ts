import type { Options, SDKUserMessage } from "@anthropic-ai/claude-agent-sdk"
import { Array, Context, Effect, Layer, Option, Predicate, Queue, Ref, Schema, Stream } from "effect"
import { ClaudeSdk, ClaudeSdkError } from "./ClaudeSdk.ts"

type SentPrompt = {
  readonly prompt: string
  readonly uuid: string | undefined
  readonly options: Options
}

type Reply = Stream.Stream<unknown, ClaudeSdkError>

const TextBlock = Schema.Struct({ type: Schema.Literal("text"), text: Schema.String })

const textOf = (message: SDKUserMessage) =>
  Predicate.isString(message.message.content)
    ? message.message.content
    : Array.join(Array.map(Array.filter(message.message.content, Schema.is(TextBlock)), (block) => block.text), "\n")

export class FakeClaudeSdk extends Context.Service<FakeClaudeSdk, {
  readonly requests: Effect.Effect<ReadonlyArray<SentPrompt>>
  readonly opened: Effect.Effect<ReadonlyArray<Options>>
  readonly environments: Effect.Effect<ReadonlyArray<Record<string, string>>>
  readonly steered: Effect.Effect<ReadonlyArray<SDKUserMessage>>
  readonly interrupts: Effect.Effect<number>
  reply(replies: ReadonlyArray<Reply>): Effect.Effect<void>
  emit(frames: ReadonlyArray<unknown>): Effect.Effect<void>
  stillQueuedOnInterrupt(uuids: ReadonlyArray<string>): Effect.Effect<void>
}>()("sth-pocket/assistant/agent/FakeClaudeSdk") {
  static readonly layer = Layer.effectContext(Effect.gen(function*() {
    const requests = yield* Ref.make<ReadonlyArray<SentPrompt>>([])
    const opened = yield* Ref.make<ReadonlyArray<Options>>([])
    const environments = yield* Ref.make<ReadonlyArray<Record<string, string>>>([])
    const steered = yield* Ref.make<ReadonlyArray<SDKUserMessage>>([])
    const interrupts = yield* Ref.make(0)
    const replies = yield* Ref.make<ReadonlyArray<Reply>>([])
    const stillQueued = yield* Ref.make<ReadonlyArray<string>>([])
    const unprompted = yield* Queue.unbounded<unknown>()

    const nextReply = Ref.modify(replies, (queued) => [Array.head(queued), Array.drop(queued, 1)] as const)

    const answer = (options: Options) => (message: SDKUserMessage) =>
      Stream.unwrap(Effect.gen(function*() {
        yield* Ref.update(requests, Array.append({ prompt: textOf(message), uuid: message.uuid, options }))

        const reply = yield* nextReply

        return Option.getOrElse(reply, () => Stream.fail(new ClaudeSdkError({ cause: "no reply scripted" })))
      }))

    const open = Effect.fnUntraced(function*(request: {
      readonly input: Stream.Stream<SDKUserMessage>
      readonly options: Options
      readonly environment: Record<string, string>
    }) {
      yield* Ref.update(opened, Array.append(request.options))
      yield* Ref.update(environments, Array.append(request.environment))

      return {
        output: Stream.merge(request.input.pipe(Stream.flatMap(answer(request.options))), Stream.fromQueue(unprompted)),
        streamInput: (messages: ReadonlyArray<SDKUserMessage>) => Ref.update(steered, Array.appendAll(messages)),
        interrupt: Effect.andThen(
          Ref.update(interrupts, (count) => count + 1),
          Effect.map(Ref.get(stillQueued), (uuids) => ({ still_queued: Array.copy(uuids) }))
        )
      }
    })

    return Context.make(ClaudeSdk, ClaudeSdk.of({ open })).pipe(
      Context.add(FakeClaudeSdk, FakeClaudeSdk.of({
        requests: Ref.get(requests),
        opened: Ref.get(opened),
        environments: Ref.get(environments),
        steered: Ref.get(steered),
        interrupts: Ref.get(interrupts),
        reply: (more) => Ref.update(replies, Array.appendAll(more)),
        emit: (frames) => Queue.offerAll(unprompted, frames).pipe(Effect.asVoid),
        stillQueuedOnInterrupt: (uuids) => Ref.set(stillQueued, uuids)
      }))
    )
  }))
}

export const sdkMessages = {
  init: (sessionId: string) => ({ type: "system", subtype: "init", session_id: sessionId, tools: [], mcp_servers: [] }),

  textDelta: (text: string) => ({
    type: "stream_event",
    parent_tool_use_id: null,
    event: { type: "content_block_delta", index: 0, delta: { type: "text_delta", text } }
  }),

  assistantText: (entry: { readonly sessionId: string; readonly uuid: string; readonly text: string }) => ({
    type: "assistant",
    parent_tool_use_id: null,
    session_id: entry.sessionId,
    uuid: entry.uuid,
    message: { role: "assistant", content: [{ type: "text", text: entry.text }] }
  }),

  toolUse: (call: { readonly id: string; readonly name: string; readonly input: object }) => ({
    type: "assistant",
    parent_tool_use_id: null,
    message: { role: "assistant", content: [{ type: "tool_use", ...call }] }
  }),

  toolResult: (result: { readonly id: string; readonly isError: boolean }) => ({
    type: "user",
    parent_tool_use_id: null,
    message: {
      role: "user",
      content: [{ type: "tool_result", tool_use_id: result.id, is_error: result.isError, content: "done" }]
    }
  }),

  success: { type: "result", subtype: "success", is_error: false, result: "done" },

  failure: (error: string) => ({ type: "result", subtype: "error_during_execution", is_error: true, errors: [error] })
}
