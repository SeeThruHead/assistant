import { type Options, query, type SDKControlInterruptResponse, type SDKUserMessage } from "@anthropic-ai/claude-agent-sdk"
import { Context, Effect, Layer, Schema, type Scope, Stream } from "effect"

export class ClaudeSdkError extends Schema.TaggedError<ClaudeSdkError>()("ClaudeSdkError", {
  cause: Schema.Defect()
}) {}

const sdkFailed = (cause: unknown) => new ClaudeSdkError({ cause })

export class ClaudeSdk extends Context.Service<ClaudeSdk, {
  open(request: {
    readonly input: Stream.Stream<SDKUserMessage>
    readonly options: Options
  }): Effect.Effect<{
    readonly output: Stream.Stream<unknown, ClaudeSdkError>
    streamInput(messages: ReadonlyArray<SDKUserMessage>): Effect.Effect<void, ClaudeSdkError>
    readonly interrupt: Effect.Effect<SDKControlInterruptResponse | undefined, ClaudeSdkError>
  }, never, Scope.Scope>
}>()("sth-pocket/assistant/agent/ClaudeSdk") {
  static readonly layer = Layer.succeed(
    ClaudeSdk,
    ClaudeSdk.of({
      open: Effect.fnUntraced(function*({ input, options }) {
        const abort = yield* Effect.acquireRelease(
          Effect.sync(() => new AbortController()),
          (controller) => Effect.sync(() => controller.abort())
        )

        const running = yield* Effect.acquireRelease(
          Effect.sync(() => query({ prompt: Stream.toAsyncIterable(input), options: { ...options, abortController: abort } })),
          (session) => Effect.sync(() => session.close())
        )

        return {
          output: Stream.fromAsyncIterable(running, sdkFailed),
          streamInput: (messages: ReadonlyArray<SDKUserMessage>) =>
            Effect.tryPromise({
              try: () => running.streamInput(Stream.toAsyncIterable(Stream.fromIterable(messages))),
              catch: sdkFailed
            }),
          interrupt: Effect.tryPromise({ try: () => running.interrupt(), catch: sdkFailed })
        }
      })
    })
  )
}
