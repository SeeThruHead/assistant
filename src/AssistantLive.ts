import { BunServices } from "@effect/platform-bun"
import { SqliteClient, SqliteMigrator } from "@effect/sql-sqlite-bun"
import { Effect, Layer } from "effect"
import { SecureRandom } from "effect/crypto"
import { Migrator } from "effect/sql"
import { Agent } from "./agent/Agent.ts"
import { ClaudeSdk } from "./agent/ClaudeSdk.ts"
import { Assistant } from "./assistant/Assistant.ts"
import { AssistantConfig } from "./config/AssistantConfig.ts"
import { ConversationLog, conversationLogMigrations } from "./conversation/ConversationLog.ts"
import { RouterClient } from "./mcp/RouterClient.ts"
import { ChatLive } from "./server/ChatLive.ts"
import { threadListsMigrations } from "./server/ThreadLists.ts"
import { ThreadSessions } from "./session/ThreadSessions.ts"
import { threadStorageMigrations } from "./thread/ThreadStorage.ts"
import { toolDefinitionsMigrations } from "./tools/ToolDefinitions.ts"
import { toolGrantsMigrations } from "./tools/ToolGrants.ts"

const migrations = {
  ...conversationLogMigrations,
  ...threadStorageMigrations,
  ...toolGrantsMigrations,
  ...toolDefinitionsMigrations,
  ...threadListsMigrations
}

export const databaseLayer = (filename: string) =>
  SqliteMigrator.layer({ loader: Migrator.fromRecord(migrations) }).pipe(
    Layer.provideMerge(SqliteClient.layer({ filename }))
  )

const database = Layer.unwrap(Effect.gen(function*() {
  const config = yield* AssistantConfig

  return databaseLayer(config.databaseFile)
}))

const infrastructure = database.pipe(
  Layer.provideMerge(AssistantConfig.layer),
  Layer.provideMerge(BunServices.layer)
)

const agentRuntime = Layer.mergeAll(ThreadSessions.layer, SecureRandom.layerWebCrypto, RouterClient.layer).pipe(
  Layer.provideMerge(ClaudeSdk.layer)
)

export const AssistantLive = Layer.mergeAll(
  Assistant.layer.pipe(Layer.provide([Agent.layer, ConversationLog.layer])),
  ChatLive
).pipe(
  Layer.provideMerge(agentRuntime),
  Layer.provideMerge(infrastructure)
)
