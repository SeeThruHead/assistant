import { ThreadId } from "@chat-primitives/core/protocol"
import { Context, Effect, FileSystem, Layer, Path, type Scope } from "effect"
import { AssistantConfig } from "../config/AssistantConfig.ts"

export class GhostHomes extends Context.Service<GhostHomes, {
  home(ghost: ThreadId.GhostThreadId): Effect.Effect<{ readonly CLAUDE_CONFIG_DIR: string }, never, Scope.Scope>
}>()("sth-pocket/assistant/session/GhostHomes") {
  static readonly layer = Layer.effect(
    GhostHomes,
    Effect.gen(function*() {
      const fs = yield* FileSystem.FileSystem
      const path = yield* Path.Path
      const config = yield* AssistantConfig
      const credentials = path.join(config.claudeConfigDirectory, ".credentials.json")

      yield* fs.remove(config.ghostHomesDirectory, { recursive: true, force: true }).pipe(Effect.orDie)
      yield* fs.makeDirectory(config.ghostHomesDirectory, { recursive: true, mode: 0o700 }).pipe(Effect.orDie)

      const create = Effect.fnUntraced(function*(directory: string) {
        yield* fs.makeDirectory(directory, { mode: 0o700 })
        yield* fs.symlink(credentials, path.join(directory, ".credentials.json"))

        return { CLAUDE_CONFIG_DIR: directory }
      }, Effect.orDie)

      const discard = (directory: string) =>
        fs.remove(directory, { recursive: true, force: true }).pipe(
          Effect.catch((error) => Effect.logWarning("Could not delete a ghost thread's home", error))
        )

      const home = (ghost: ThreadId.GhostThreadId) => {
        const directory = path.join(config.ghostHomesDirectory, ghost)

        return Effect.acquireRelease(create(directory), () => discard(directory))
      }

      return GhostHomes.of({ home })
    })
  )
}
