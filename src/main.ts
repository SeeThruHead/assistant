import { BunRuntime } from "@effect/platform-bun"
import { Effect, Layer, Stream } from "effect"
import { Assistant } from "./assistant/Assistant.ts"
import { AssistantLive } from "./AssistantLive.ts"
import { PocketClient, PocketConfig } from "./pocket/PocketClient.ts"
import { PocketLink } from "./pocket/PocketLink.ts"
import { StableIds } from "./pocket/StableIds.ts"
import { Schedules } from "./schedules/Schedules.ts"

const program = Effect.gen(function*() {
  const assistant = yield* Assistant
  const schedules = yield* Schedules
  const pocket = yield* PocketLink

  yield* Effect.forkChild(assistant.resumeUnfinished)
  yield* Effect.forkChild(pocket.serve)

  yield* Effect.log("Assistant running")

  yield* schedules.messages.pipe(Stream.runForEach(pocket.send))
})

const pocketLink = PocketLink.layer.pipe(
  Layer.provide([PocketClient.layer, StableIds.layer]),
  Layer.provide(PocketConfig.layer)
)

program.pipe(
  Effect.provide(Layer.mergeAll(Schedules.layer, pocketLink).pipe(Layer.provideMerge(AssistantLive))),
  BunRuntime.runMain
)
