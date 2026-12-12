import { assert, describe, it } from "@effect/vitest"
import { Context, Option, PrimaryKey, Schema } from "effect"
import { ClusterSchema } from "effect/cluster"
import * as Rpcs from "./Rpcs.ts"
import * as Reference from "./testing/ReferenceThread.ts"

const commandId = Reference.uuidAt(1)

const rpcOf = (group: typeof Rpcs.ThreadCommands, tag: string) => Option.fromUndefinedOr(group.requests.get(tag))

const isPersisted = (group: typeof Rpcs.ThreadCommands, tag: string): Option.Option<boolean> =>
  Option.map(rpcOf(group, tag), (rpc) => Context.get(rpc.annotations, ClusterSchema.Persisted))

const commandTags = [...Rpcs.ThreadCommands.requests.keys()]

const keyOf = (tag: string, encoded: unknown): Option.Option<string> =>
  Option.flatMap(rpcOf(Rpcs.ThreadCommands, tag), (rpc) => {
    const payload: unknown = Schema.decodeUnknownSync(rpc.payloadSchema)(encoded)

    return PrimaryKey.isPrimaryKey(payload) ? Option.some(PrimaryKey.value(payload)) : Option.none()
  })

describe("Rpcs", () => {
  it("keys send by its commandId, so a redelivered send is stored once", () => {
    const send = {
      commandId,
      threadId: "thread-1",
      messageId: Reference.uuidAt(2),
      parts: [{ type: "text", text: "hi" }],
      mode: "queue",
      settings: {}
    }

    assert.deepStrictEqual(keyOf("send", send), Option.some(commandId))
    assert.deepStrictEqual(keyOf("resumeQueue", { commandId, threadId: "thread-1" }), Option.some(commandId))
  })

  it("persists every thread command in the Cluster group except provideSecret", () => {
    commandTags
      .filter((tag) => tag !== "provideSecret")
      .forEach((tag) => assert.deepStrictEqual(isPersisted(Rpcs.PersistedThreadCommands, tag), Option.some(true), tag))
    assert.deepStrictEqual(isPersisted(Rpcs.PersistedThreadCommands, "provideSecret"), Option.some(false))
  })

  it("persists nothing in the plain group the ghost entity uses", () => {
    commandTags.forEach((tag) => assert.deepStrictEqual(isPersisted(Rpcs.ThreadCommands, tag), Option.some(false), tag))
  })

  it("serves the whole command group from both entities and every group from ChatRpcs", () => {
    assert.deepStrictEqual([...Rpcs.ThreadEntity.protocol.requests.keys()], commandTags)
    assert.deepStrictEqual([...Rpcs.GhostThreadEntity.protocol.requests.keys()], commandTags)
    assert.includeMembers(
      [...Rpcs.ChatRpcs.requests.keys()],
      [
        ...commandTags,
        "subscribe",
        "snapshot",
        "listThreads",
        "search",
        "beginUpload",
        "fileAccess",
        "listGrants",
        "serverInfo",
        "present"
      ]
    )
  })
})
