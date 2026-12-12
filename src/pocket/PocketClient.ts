import { BunSocket } from "@effect/platform-bun"
import { AgentRpcs, Ids } from "@sth-pocket/protocol"
import { Config, Context, Effect, FileSystem, Layer, Path, Redacted, Schema, String } from "effect"
import { RpcClient, type RpcClientError, RpcSerialization } from "effect/rpc"

export class PocketTokenUnavailable extends Schema.TaggedError<PocketTokenUnavailable>()("PocketTokenUnavailable", {
  tokenFile: Schema.String,
  cause: Schema.Defect()
}) {}

export class PocketConfig extends Context.Service<PocketConfig, {
  readonly url: string
  readonly agentId: Ids.AgentId
  readonly token: Redacted.Redacted
}>()("sth-pocket/assistant/pocket/PocketConfig") {
  static readonly layer = Layer.effect(
    PocketConfig,
    Effect.gen(function*() {
      const fs = yield* FileSystem.FileSystem
      const path = yield* Path.Path
      const home = yield* Config.NonEmptyString("HOME")
      const url = yield* Config.NonEmptyString("POCKET_URL").pipe(Config.withDefault("ws://127.0.0.1:8795"))
      const agentId = yield* Config.schema(Ids.AgentId, "POCKET_AGENT_ID").pipe(Config.withDefault(Ids.AgentId.make("assistant")))
      const tokenFile = yield* Config.NonEmptyString("POCKET_AGENT_TOKEN_FILE").pipe(
        Config.withDefault(path.join(home, ".config/sth-pocket/assistant-token"))
      )
      const token = yield* fs.readFileString(tokenFile).pipe(
        Effect.map(String.trim),
        Effect.map(Redacted.make),
        Effect.mapError((cause) => new PocketTokenUnavailable({ tokenFile, cause }))
      )

      return PocketConfig.of({ url, agentId, token })
    })
  )
}

export class PocketClient extends Context.Service<
  PocketClient,
  RpcClient.FromGroup<typeof AgentRpcs.AgentRpcs, RpcClientError.RpcClientError>
>()("sth-pocket/assistant/pocket/PocketClient") {
  static readonly layer = Layer.unwrap(Effect.gen(function*() {
    const config = yield* PocketConfig

    const socket = RpcClient.layerProtocolSocket({ retryTransientErrors: true }).pipe(
      Layer.provide(
        BunSocket.layerWebSocket(`${config.url}/rpc/agent`, {
          headers: { authorization: `Bearer ${Redacted.value(config.token)}` }
        })
      ),
      Layer.provide(RpcSerialization.layerJson)
    )

    return Layer.effect(PocketClient, RpcClient.make(AgentRpcs.AgentRpcs)).pipe(Layer.provide(socket))
  }))
}
