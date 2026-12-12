import { ThreadId } from "@chat-primitives/core/protocol"
import { BunServices } from "@effect/platform-bun"
import { assert, describe, it } from "@effect/vitest"
import { Context, Effect, Exit, FileSystem, Layer, Path, Redacted, Scope } from "effect"
import { AssistantConfig } from "../config/AssistantConfig.ts"
import { GhostHomes } from "./GhostHomes.ts"

const ghost = ThreadId.GhostThreadId.make("ghost_6f1f3c52-55b8-4d3c-9d0a-0b8f3f6f8c01")

const configIn = (root: string) =>
  Layer.succeed(
    AssistantConfig,
    AssistantConfig.of({
      model: "claude-opus-5-5",
      databaseFile: ":memory:",
      workDirectory: root,
      claudeConfigDirectory: `${root}/claude`,
      ghostHomesDirectory: `${root}/ghosts`,
      timeZone: "America/Toronto",
      router: { url: "https://router.test/mcp", token: Redacted.make("router-secret") }
    })
  )

describe("GhostHomes", () => {
  it.effect("gives a ghost its own private Claude home that shares the sign-in, and deletes it when the ghost closes", () =>
    Effect.gen(function*() {
      const fs = yield* FileSystem.FileSystem
      const path = yield* Path.Path
      const root = yield* fs.makeTempDirectoryScoped()
      const homes = yield* Layer.build(GhostHomes.layer.pipe(Layer.provide(configIn(root)))).pipe(Effect.map(Context.get(GhostHomes)))
      const ghostScope = yield* Scope.make()

      const home = yield* homes.home(ghost).pipe(Scope.provide(ghostScope))
      const info = yield* fs.stat(home.CLAUDE_CONFIG_DIR)
      const credentials = yield* fs.readLink(path.join(home.CLAUDE_CONFIG_DIR, ".credentials.json"))

      yield* Scope.close(ghostScope, Exit.void)

      const remains = yield* fs.exists(home.CLAUDE_CONFIG_DIR)

      assert.strictEqual(home.CLAUDE_CONFIG_DIR, path.join(root, "ghosts", ghost))
      assert.strictEqual(Number(info.mode) & 0o777, 0o700)
      assert.strictEqual(credentials, path.join(root, "claude", ".credentials.json"))
      assert.isFalse(remains)
    }).pipe(Effect.provide(BunServices.layer)))
})
