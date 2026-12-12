import { assert, describe, it } from "@effect/vitest"
import { Exit, Schema } from "effect"
import * as Processing from "./Processing.ts"
import { isUnread } from "./ThreadList.ts"
import * as ThreadId from "./ThreadId.ts"
import { Sequence } from "./Ids.ts"

const decodes = (schema: Schema.Codec<unknown, string>, value: string): boolean =>
  Exit.isSuccess(Schema.decodeExit(schema)(value))

const provider = (retention: typeof Processing.ProviderRetention.Type, trainsOnData: boolean) =>
  Processing.Processing.cases.Provider.make({ name: "a provider", retention, trainsOnData })

const Uuid = Schema.String.check(Schema.isUUID())

describe("ThreadId", () => {
  it.prop("F15: no string decodes as both a ghost and a persistent thread id", [Schema.String], ([value]) => {
    assert.isFalse(decodes(ThreadId.GhostThreadId, value) && decodes(ThreadId.PersistentThreadId, value))
  })

  it.prop("F15: kind agrees with the brand a ghost_ uuid and a plain uuid decode as", [Uuid], ([uuid]) => {
    const ghost = Schema.decodeSync(ThreadId.ThreadId)(`ghost_${uuid.toLowerCase()}`)
    const persistent = Schema.decodeSync(ThreadId.ThreadId)(uuid)

    assert.strictEqual(ThreadId.kind(ghost), "ghost")
    assert.strictEqual(ThreadId.kind(persistent), "persistent")
    assert.isFalse(decodes(ThreadId.PersistentThreadId, `ghost_${uuid}`))
  })
})

describe("Processing", () => {
  it.each([
    [Processing.Processing.cases.Device.make({}), 0],
    [Processing.Processing.cases.SelfHosted.make({ host: "sthdev" }), 1],
    [provider(Processing.ProviderRetention.cases.None.make({}), false), 2],
    [provider(Processing.ProviderRetention.cases.Days.make({ days: 30 }), false), 3],
    [provider(Processing.ProviderRetention.cases.Unknown.make({}), false), 4],
    [provider(Processing.ProviderRetention.cases.None.make({}), true), 4]
  ] as const)("ranks %j as %i", (route, rank) => {
    assert.strictEqual(Processing.rank(route), rank)
  })

  it("lets a route run only at or below the thread's floor", () => {
    const selfHosted = Processing.Processing.cases.SelfHosted.make({ host: "sthdev" })

    assert.isTrue(Processing.within(selfHosted, "self-hosted"))
    assert.isTrue(Processing.within("any")(selfHosted))
    assert.isFalse(Processing.within(selfHosted, "device"))
    assert.strictEqual(Processing.floorRank("provider-no-training"), 3)
  })
})

describe("ThreadList", () => {
  it("is unread while the head is past what the person read", () => {
    assert.isFalse(isUnread({ head: null, readThrough: null }))
    assert.isTrue(isUnread({ head: Sequence.make(3), readThrough: null }))
    assert.isTrue(isUnread({ head: Sequence.make(3), readThrough: Sequence.make(2) }))
    assert.isFalse(isUnread({ head: Sequence.make(3), readThrough: Sequence.make(3) }))
  })
})
