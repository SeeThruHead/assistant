import { type Options, query } from "@anthropic-ai/claude-agent-sdk"
import { Context, Effect, Layer, Schema, Stream } from "effect"

export class ClaudeSdkError extends Schema.TaggedError<ClaudeSdkError>()("ClaudeSdkError", {
  cause: Schema.Defect()
}) {}

export class ClaudeSdk extends Context.Service<ClaudeSdk, {
  query(request: { readonly prompt: string; readonly options: Options }): Stream.Stream<unknown, ClaudeSdkError>
}>()("sth-pocket/assistant/agent/ClaudeSdk") {
  static readonly layer = Layer.succeed(
    ClaudeSdk,
    ClaudeSdk.of({
      query: ({ prompt, options }) =>
        Stream.unwrap(Effect.gen(function*() {
          const abort = yield* Effect.acquireRelease(
            Effect.sync(() => new AbortController()),
            (controller) => Effect.sync(() => controller.abort())
          )

          return Stream.fromAsyncIterable(
            query({ prompt, options: { ...options, abortController: abort } }),
            (cause) => new ClaudeSdkError({ cause })
          )
        }))
    })
  )
}
