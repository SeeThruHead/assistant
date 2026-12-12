import { BunRuntime } from "@effect/platform-bun"
import { Effect, Layer, Stream } from "effect"
import { Assistant } from "./assistant/Assistant.ts"
import { AssistantLive } from "./AssistantLive.ts"
import { Schedules } from "./schedules/Schedules.ts"

const program = Effect.gen(function*() {
  const assistant = yield* Assistant
  const schedules = yield* Schedules

  yield* Effect.forkChild(assistant.resumeUnfinished)

  yield* Effect.log("Assistant running")

  yield* schedules.messages.pipe(
    Stream.runForEach((message) => Effect.log("New message to Shane", message.title, message.turn))
  )
})

program.pipe(
  Effect.provide(Schedules.layer.pipe(Layer.provideMerge(AssistantLive))),
  BunRuntime.runMain
)
