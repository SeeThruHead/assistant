import { BunRuntime } from "@effect/platform-bun"
import { Effect, Layer, Stream } from "effect"
import { Assistant } from "./assistant/Assistant.ts"
import { AssistantLive } from "./AssistantLive.ts"
import { ThreadWriter } from "./chat/ThreadWriter.ts"
import { PocketClient, PocketConfig } from "./pocket/PocketClient.ts"
import { PocketLink } from "./pocket/PocketLink.ts"
import { StableIds } from "./pocket/StableIds.ts"
import { Schedules } from "./schedules/Schedules.ts"
import { ChatServer } from "./server/ChatServer.ts"
import { ChatServerConfig } from "./server/ChatServerConfig.ts"

const program = Effect.gen(function*() {
  const assistant = yield* Assistant
  const schedules = yield* Schedules
  const pocket = yield* PocketLink
  const writer = yield* ThreadWriter

  yield* Effect.forkChild(assistant.resumeUnfinished)
  yield* Effect.forkChild(pocket.serve)
  yield* Effect.forkChild(writer.recover)

  yield* Effect.log("Assistant running")

  yield* schedules.messages.pipe(Stream.runForEach(pocket.send))
})

const pocketLink = PocketLink.layer.pipe(
  Layer.provide([PocketClient.layer, StableIds.layer]),
  Layer.provide(PocketConfig.layer)
)

const chatServer = ChatServer.pipe(Layer.provide(ChatServerConfig.layer))

program.pipe(
  Effect.provide(Layer.mergeAll(Schedules.layer, pocketLink, chatServer).pipe(Layer.provideMerge(AssistantLive))),
  BunRuntime.runMain
)
