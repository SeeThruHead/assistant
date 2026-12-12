import { Schema } from "effect"
import { Actor } from "./Actor.ts"
import { GrantId, Instant } from "./Ids.ts"
import { ToolIdentity } from "./MessagePart.ts"
import { PersistentThreadId } from "./ThreadId.ts"

export const GrantScope = Schema.Union([
  Schema.TaggedStruct("Thread", { threadId: PersistentThreadId }),
  Schema.TaggedStruct("Group", { group: Schema.Array(Schema.String) }),
  Schema.TaggedStruct("Account", {})
]).pipe(Schema.toTaggedUnion("_tag"))

export const Grant = Schema.Struct({
  grantId: GrantId,
  tool: ToolIdentity,
  toolDefinitionHash: Schema.NonEmptyString,
  scope: GrantScope,
  label: Schema.String,
  grantedAt: Instant,
  grantedBy: Actor,
  expiresAt: Schema.NullOr(Instant)
})
