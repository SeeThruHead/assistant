import type { Options } from "@anthropic-ai/claude-agent-sdk"
import { Array, Context, Effect, Layer, Option, Ref, Stream } from "effect"
import { ClaudeSdk, ClaudeSdkError } from "./ClaudeSdk.ts"

type SdkRequest = { readonly prompt: string; readonly options: Options }

type Reply = Stream.Stream<unknown, ClaudeSdkError>

export class FakeClaudeSdk extends Context.Service<FakeClaudeSdk, {
  readonly requests: Effect.Effect<ReadonlyArray<SdkRequest>>
  reply(replies: ReadonlyArray<Reply>): Effect.Effect<void>
}>()("sth-pocket/assistant/agent/FakeClaudeSdk") {
  static readonly layer = Layer.effectContext(Effect.gen(function*() {
    const requests = yield* Ref.make<ReadonlyArray<SdkRequest>>([])
    const replies = yield* Ref.make<ReadonlyArray<Reply>>([])

    const nextReply = Ref.modify(replies, (queued) => [Array.head(queued), Array.drop(queued, 1)] as const)

    const query = (request: SdkRequest) =>
      Stream.unwrap(Effect.gen(function*() {
        yield* Ref.update(requests, Array.append(request))

        const reply = yield* nextReply

        return Option.getOrElse(reply, () => Stream.fail(new ClaudeSdkError({ cause: "no reply scripted" })))
      }))

    return Context.make(ClaudeSdk, ClaudeSdk.of({ query })).pipe(
      Context.add(FakeClaudeSdk, FakeClaudeSdk.of({
        requests: Ref.get(requests),
        reply: (more) => Ref.update(replies, Array.appendAll(more))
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
