import type { Options } from "@anthropic-ai/claude-agent-sdk"
import { Array, Context, Effect, Layer, Option, Queue, Ref, Stream } from "effect"
import { ClaudeSdk } from "../../agent/ClaudeSdk.ts"

export type ScriptedSession = {
  readonly options: Options
  readonly received: Ref.Ref<ReadonlyArray<string>>
  readonly open: Ref.Ref<boolean>
  readonly frames: Queue.Queue<unknown>
}

const interrupted = { type: "result", subtype: "error_during_execution", is_error: true, errors: ["interrupted"] }

export class ScriptedSdk extends Context.Service<ScriptedSdk, {
  sessionFor(messageIds: ReadonlyArray<string>): Effect.Effect<Option.Option<ScriptedSession>>
}>()("test/ScriptedSdk") {
  static readonly layer = Layer.effectContext(Effect.gen(function*() {
    const sessions = yield* Ref.make<ReadonlyArray<ScriptedSession>>([])

    const open = Effect.fnUntraced(function*(request: { readonly input: Stream.Stream<{ readonly uuid?: string | undefined }>; readonly options: Options }) {
      const session: ScriptedSession = {
        options: request.options,
        received: yield* Ref.make<ReadonlyArray<string>>([]),
        open: yield* Ref.make(true),
        frames: yield* Queue.unbounded<unknown>()
      }
      const remember = (message: { readonly uuid?: string | undefined }) => Ref.update(session.received, Array.appendAll(Option.toArray(Option.fromNullishOr(message.uuid))))

      yield* Ref.update(sessions, Array.append(session))
      yield* Effect.addFinalizer(() => Ref.set(session.open, false))
      yield* Effect.forkScoped(Stream.runForEach(request.input, remember))

      return {
        output: Stream.fromQueue(session.frames),
        streamInput: (messages: ReadonlyArray<{ readonly uuid?: string | undefined }>) => Effect.forEach(messages, remember, { discard: true }),
        interrupt: Effect.as(Queue.offer(session.frames, interrupted), undefined)
      }
    })

    const holds = (messageIds: ReadonlyArray<string>) => (session: ScriptedSession) =>
      Effect.map(Ref.get(session.received), (received) => Array.some(received, (id) => Array.contains(messageIds, id)))

    const sessionFor = Effect.fnUntraced(function*(messageIds: ReadonlyArray<string>) {
      const openNewestFirst = yield* Effect.filter(Array.reverse(yield* Ref.get(sessions)), (session) => Ref.get(session.open))
      const holding = yield* Effect.filter(openNewestFirst, holds(messageIds))

      return Option.orElse(Array.head(holding), () => Array.head(openNewestFirst))
    })

    return Context.make(ClaudeSdk, ClaudeSdk.of({ open })).pipe(Context.add(ScriptedSdk, ScriptedSdk.of({ sessionFor })))
  }))
}
