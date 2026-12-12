import { Config, Context, Effect, Layer, Redacted, Schema, String } from "effect"
import { ChildProcess, ChildProcessSpawner } from "effect/process"

export class WebTokenUnavailable extends Schema.TaggedError<WebTokenUnavailable>()("WebTokenUnavailable", {
  cause: Schema.Defect()
}) {}

export class ChatServerConfig extends Context.Service<ChatServerConfig, {
  readonly hostname: string
  readonly port: number
  readonly token: Redacted.Redacted<string>
}>()("sth-pocket/assistant/server/ChatServerConfig") {
  static readonly layer = Layer.effect(
    ChatServerConfig,
    Effect.gen(function*() {
      const spawner = yield* ChildProcessSpawner.ChildProcessSpawner
      const hostname = yield* Config.NonEmptyString("STH_POCKET_ASSISTANT_WEB_HOST").pipe(Config.withDefault("127.0.0.1"))
      const port = yield* Config.Port("STH_POCKET_ASSISTANT_WEB_PORT").pipe(Config.withDefault(8798))
      const token = yield* spawner.string(ChildProcess.make("sth-bao", ["get", "operator/assistant/web-token", "value"])).pipe(
        Effect.map(String.trim),
        Effect.map(Redacted.make),
        Effect.mapError((cause) => new WebTokenUnavailable({ cause }))
      )

      return ChatServerConfig.of({ hostname, port, token })
    })
  )
}
