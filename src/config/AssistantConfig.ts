import { Config, Context, Effect, FileSystem, Layer, Path, Redacted, Schema, String } from "effect"
import { ChildProcess, ChildProcessSpawner } from "effect/process"

export class RouterTokenUnavailable extends Schema.TaggedError<RouterTokenUnavailable>()("RouterTokenUnavailable", {
  cause: Schema.Defect()
}) {}

export class AssistantConfig extends Context.Service<AssistantConfig, {
  readonly model: string
  readonly databaseFile: string
  readonly workDirectory: string
  readonly claudeConfigDirectory: string
  readonly ghostHomesDirectory: string
  readonly timeZone: string
  readonly router: {
    readonly url: string
    readonly token: Redacted.Redacted<string>
  }
}>()("sth-pocket/assistant/config/AssistantConfig") {
  static readonly layer = Layer.effect(
    AssistantConfig,
    Effect.gen(function*() {
      const fs = yield* FileSystem.FileSystem
      const path = yield* Path.Path
      const spawner = yield* ChildProcessSpawner.ChildProcessSpawner

      const home = yield* Config.NonEmptyString("HOME")
      const stateDirectory = yield* Config.NonEmptyString("STH_POCKET_ASSISTANT_HOME").pipe(
        Config.withDefault(path.join(home, ".local/share/sth-pocket/assistant"))
      )
      const model = yield* Config.NonEmptyString("STH_POCKET_ASSISTANT_MODEL").pipe(Config.withDefault("claude-opus-5-5"))
      const routerUrl = yield* Config.NonEmptyString("STH_MCP_ROUTER_URL").pipe(Config.withDefault("https://mcp.sthloc.vip/mcp"))
      const workDirectory = path.join(stateDirectory, "work")
      const claudeConfigDirectory = yield* Config.NonEmptyString("CLAUDE_CONFIG_DIR").pipe(
        Config.withDefault(path.join(home, ".claude"))
      )
      const memoryDirectory = yield* Config.NonEmptyString("XDG_RUNTIME_DIR").pipe(Config.withDefault("/dev/shm"))

      yield* fs.makeDirectory(workDirectory, { recursive: true })

      const token = yield* spawner.string(
        ChildProcess.make("sth-bao", ["get", "shared/mcp-router/password", "value"])
      ).pipe(
        Effect.map(String.trim),
        Effect.map(Redacted.make),
        Effect.mapError((cause) => new RouterTokenUnavailable({ cause }))
      )

      return AssistantConfig.of({
        model,
        databaseFile: path.join(stateDirectory, "assistant.sqlite"),
        workDirectory,
        claudeConfigDirectory,
        ghostHomesDirectory: path.join(memoryDirectory, "assistant-ghosts"),
        timeZone: "America/Toronto",
        router: { url: routerUrl, token }
      })
    })
  )
}
