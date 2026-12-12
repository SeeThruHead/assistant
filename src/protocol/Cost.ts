import { Array, Schema } from "effect"
import { dual } from "effect/Function"

export const Cost = Schema.Struct({
  amount: Schema.Finite.check(Schema.isGreaterThanOrEqualTo(0)),
  currency: Schema.String.check(Schema.isPattern(/^[A-Z]{3}$/)),
  estimated: Schema.Boolean
})

export type Cost = typeof Cost.Type

const sameCurrency = (self: Cost, that: Cost): Cost => ({
  amount: self.amount + that.amount,
  currency: self.currency,
  estimated: self.estimated || that.estimated
})

export const add: {
  (cost: Cost): (totals: ReadonlyArray<Cost>) => ReadonlyArray<Cost>
  (totals: ReadonlyArray<Cost>, cost: Cost): ReadonlyArray<Cost>
} = dual(2, (totals: ReadonlyArray<Cost>, cost: Cost): ReadonlyArray<Cost> =>
  totals.some((total) => total.currency === cost.currency)
    ? totals.map((total) => (total.currency === cost.currency ? sameCurrency(total, cost) : total))
    : Array.append(totals, cost)
)
