import { Rpcs, type ThreadId, type ThreadState } from "@chat-primitives/core/protocol"
import { BunHttpServer, BunServices, BunSocket } from "@effect/platform-bun"
import { Context, Effect, Exit, FileSystem, Layer, Path, Redacted, Scope, SynchronizedRef } from "effect"
import { SecureRandom } from "effect/crypto"
import { HttpServer } from "effect/http"
import { NetAddress } from "effect/net"
import { RpcClient, type RpcClientError, type RpcGroup, RpcSerialization } from "effect/rpc"
import { databaseLayer } from "../../AssistantLive.ts"
import { ThreadWriter } from "../../chat/ThreadWriter.ts"
import { AssistantConfig } from "../../config/AssistantConfig.ts"
import { FakeRouterClient } from "../../mcp/FakeRouterClient.ts"
import { ThreadSessions } from "../../session/ThreadSessions.ts"
import { ThreadEventLog } from "../../thread/ThreadEventLog.ts"
import { ChatLive } from "../ChatLive.ts"
import { chatRoutes } from "../ChatServer.ts"
import { ChatServerConfig } from "../ChatServerConfig.ts"
import { ScriptedSdk } from "./ScriptedSdk.ts"

export type ChatClient = RpcClient.RpcClient<RpcGroup.Rpcs<typeof Rpcs.ChatRpcs>, RpcClientError.RpcClientError>

export type Serialization = "json" | "ndjson"

type Setup = { readonly databaseFile: string; readonly ghostHomes: string; readonly token: Redacted.Redacted<string> }

type Running = {
  readonly server: Scope.Closeable
  readonly sockets: Scope.Closeable
  readonly port: number
  readonly sdk: ScriptedSdk["Service"]
  readonly log: ThreadEventLog["Service"]
}

const anyFreePort = 0

const serverLayer = (setup: Setup, port: number) =>
  chatRoutes.pipe(
    Layer.provideMerge(BunHttpServer.layer({ hostname: "127.0.0.1", port })),
    Layer.provideMerge(ChatLive),
    Layer.provideMerge(Layer.mergeAll(
      ThreadSessions.layer,
      SecureRandom.layerWebCrypto,
      FakeRouterClient.layer,
      Layer.succeed(ChatServerConfig, ChatServerConfig.of({ hostname: "127.0.0.1", port, token: setup.token })),
      Layer.succeed(AssistantConfig, AssistantConfig.of({
        model: "claude-opus-5-5",
        databaseFile: setup.databaseFile,
        workDirectory: "/nonexistent/work",
        claudeConfigDirectory: "/nonexistent/claude",
        ghostHomesDirectory: setup.ghostHomes,
        timeZone: "America/Toronto",
        router: { url: "https://router.test/mcp", token: Redacted.make("router-secret") }
      }))
    )),
    Layer.provideMerge(ScriptedSdk.layer),
    Layer.provideMerge(databaseLayer(setup.databaseFile)),
    Layer.provideMerge(BunServices.layer)
  )

const boundPort = (server: HttpServer.HttpServer["Service"]) => (NetAddress.isInetAddress(server.address) ? server.address.port : anyFreePort)

const socketLayer = (input: { readonly setup: Setup; readonly port: number; readonly serialization: Serialization }) =>
  RpcClient.layerProtocolSocket({ retryTransientErrors: true }).pipe(
    Layer.provide(BunSocket.layerWebSocket(`ws://127.0.0.1:${input.port}${input.serialization === "json" ? "/rpc" : "/rpc/ndjson"}`, {
      headers: { authorization: `Bearer ${Redacted.value(input.setup.token)}` }
    })),
    Layer.provide(input.serialization === "json" ? RpcSerialization.layerJson : RpcSerialization.layerNdjson)
  )

const dial = Effect.fnUntraced(function*(input: { readonly setup: Setup; readonly running: Running; readonly serialization: Serialization }) {
  const protocol = yield* Layer.buildWithScope(socketLayer({ setup: input.setup, port: input.running.port, serialization: input.serialization }), input.running.sockets)

  return yield* RpcClient.make(Rpcs.ChatRpcs).pipe(Effect.provideContext(protocol), Scope.provide(input.running.sockets))
})

export class ServerUnderTest extends Context.Service<ServerUnderTest, {
  connect(serialization: Serialization): Effect.Effect<ChatClient>
  snapshot(threadId: ThreadId.ThreadId): Effect.Effect<ThreadState.ThreadState>
  readonly sdk: Effect.Effect<ScriptedSdk["Service"]>
  readonly restart: Effect.Effect<void>
}>()("test/ServerUnderTest") {
  static readonly layer = Layer.effect(
    ServerUnderTest,
    Effect.gen(function*() {
      const fs = yield* FileSystem.FileSystem
      const path = yield* Path.Path
      const directory = yield* fs.makeTempDirectoryScoped({ prefix: "assistant-server-" })
      const harnessScope = yield* Effect.scope
      const setup: Setup = {
        databaseFile: path.join(directory, "assistant.sqlite"),
        ghostHomes: path.join(directory, "ghosts"),
        token: Redacted.make("test-web-token")
      }

      const start = Effect.fnUntraced(function*(port: number) {
        const server = yield* Scope.fork(harnessScope)
        const context = yield* Layer.buildWithScope(serverLayer(setup, port), server)

        yield* Context.get(context, FakeRouterClient).define({ server: "budget", name: "GetMonth" }, { name: "GetMonth", description: "One month of the budget." })
        yield* Effect.forkIn(Context.get(context, ThreadWriter).recover, server)

        return {
          server,
          sockets: yield* Scope.fork(harnessScope),
          port: boundPort(Context.get(context, HttpServer.HttpServer)),
          sdk: Context.get(context, ScriptedSdk),
          log: Context.get(context, ThreadEventLog)
        }
      })

      const running = yield* SynchronizedRef.make<Running>(yield* start(anyFreePort))

      const connect = (serialization: Serialization) =>
        SynchronizedRef.modifyEffect(running, (current) =>
          Effect.map(dial({ setup, running: current, serialization }), (client) => [client, current] as const))

      const restart = SynchronizedRef.updateEffect(running, Effect.fnUntraced(function*(current) {
        yield* Scope.close(current.sockets, Exit.void)
        yield* Scope.close(current.server, Exit.void)

        return yield* start(current.port)
      }))

      return ServerUnderTest.of({
        connect: (serialization) => Effect.orDie(connect(serialization)),
        snapshot: (threadId) => Effect.flatMap(SynchronizedRef.get(running), (current) => Effect.orDie(current.log.snapshot(threadId))),
        sdk: Effect.map(SynchronizedRef.get(running), (current) => current.sdk),
        restart: Effect.orDie(restart)
      })
    })
  ).pipe(Layer.provide(BunServices.layer))
}
