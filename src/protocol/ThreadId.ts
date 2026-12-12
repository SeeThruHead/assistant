import { Schema } from "effect"

const GhostPattern = /^ghost_[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/

export const GhostThreadId = Schema.String.check(Schema.isPattern(GhostPattern)).pipe(Schema.brand("GhostThreadId"))

export type GhostThreadId = typeof GhostThreadId.Type

export const PersistentThreadId = Schema.NonEmptyString.check(
  Schema.makeFilter((id: string) => !id.startsWith("ghost_") || "a persistent thread id must not start with ghost_")
).pipe(Schema.brand("PersistentThreadId"))

export type PersistentThreadId = typeof PersistentThreadId.Type

export const ThreadId = Schema.Union([GhostThreadId, PersistentThreadId])

export type ThreadId = typeof ThreadId.Type

export type Kind = "ghost" | "persistent"

export const isGhost = Schema.is(GhostThreadId)

export const kind = (id: ThreadId): Kind => (isGhost(id) ? "ghost" : "persistent")
