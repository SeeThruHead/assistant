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
import { SessionRequests } from "./session/SessionRequests.ts"
import { ThreadSessions } from "./session/ThreadSessions.ts"
import { messageAnchorsMigrations } from "./thread/MessageAnchors.ts"
import { threadEventLogMigrations } from "./thread/ThreadEventLog.ts"

const migrations = { ...conversationLogMigrations, ...threadEventLogMigrations, ...messageAnchorsMigrations }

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

export const AssistantLive = Assistant.layer.pipe(
  Layer.provide([Agent.layer, ConversationLog.layer]),
  Layer.provide([ThreadSessions.layer, SecureRandom.layerWebCrypto]),
  Layer.provide([ClaudeSdk.layer, SessionRequests.refuseAll]),
  Layer.provideMerge(infrastructure)
)
