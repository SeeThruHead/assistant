import { Schema } from "effect"
import { AgentId, ToolCallId, UserId } from "./Ids.ts"

export const Device = Schema.Literals(["web", "phone", "desktop", "wearable", "other"])

export type Device = typeof Device.Type

export const Initiator = Schema.Union([
  Schema.TaggedStruct("Person", { userId: UserId }),
  Schema.TaggedStruct("Agent", { agentId: AgentId }),
  Schema.TaggedStruct("App", { toolCallId: ToolCallId, serverName: Schema.String }),
  Schema.TaggedStruct("Schedule", { scheduleId: Schema.String }),
  Schema.TaggedStruct("Trigger", { triggerId: Schema.String }),
  Schema.TaggedStruct("Import", { source: Schema.Literals(["archive", "chatgpt", "claude"]) }),
  Schema.TaggedStruct("System", {})
]).pipe(Schema.toTaggedUnion("_tag"))

export type Initiator = typeof Initiator.Type

export const Channel = Schema.Literals(["screen", "voice"])

export type Channel = typeof Channel.Type

export const Actor = Schema.Struct({
  initiator: Initiator,
  device: Schema.NullOr(Device),
  channel: Channel
})

export type Actor = typeof Actor.Type
