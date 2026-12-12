import { assert, describe, it } from "@effect/vitest"
import { Array } from "effect"
import * as Cost from "./Cost.ts"
import * as Usage from "./Usage.ts"

const noCosts: ReadonlyArray<Cost.Cost> = []

describe("Usage", () => {
  it.prop("F11: combining usage is associative", [Usage.Usage, Usage.Usage, Usage.Usage], ([a, b, c]) => {
    assert.deepStrictEqual(Usage.combine(Usage.combine(a, b), c), Usage.combine(a, Usage.combine(b, c)))
  })

  it.prop("F11: empty usage is the identity on both sides", [Usage.Usage], ([usage]) => {
    assert.deepStrictEqual(Usage.combine(usage, Usage.empty), usage)
    assert.deepStrictEqual(Usage.combine(Usage.empty, usage), usage)
  })

  it.prop(
    "F11: the total is the same however the turns are batched",
    [Usage.Usage, Usage.Usage, Usage.Usage, Usage.Usage],
    ([a, b, c, d]) => {
      assert.deepStrictEqual(
        Usage.reducer.combineAll([a, b, c, d]),
        Usage.combine(Usage.reducer.combineAll([a, b]), Usage.reducer.combineAll([c, d]))
      )
    }
  )
})

describe("Cost", () => {
  it.prop(
    "adds each cost to the total of its own currency, one entry per currency",
    [Cost.Cost, Cost.Cost, Cost.Cost],
    (costs) => {
      const totals = Array.reduce(costs, noCosts, Cost.add)

      assert.deepStrictEqual(
        totals.map((total) => total.currency),
        Array.dedupe(costs.map((cost) => cost.currency))
      )
      totals.forEach((total) => {
        const same = costs.filter((cost) => cost.currency === total.currency)

        assert.strictEqual(
          total.amount,
          same.reduce((sum, cost) => sum + cost.amount, 0)
        )
        assert.strictEqual(
          total.estimated,
          same.some((cost) => cost.estimated)
        )
      })
    }
  )
})
