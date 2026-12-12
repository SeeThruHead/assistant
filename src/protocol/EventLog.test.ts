import { assert, describe, it } from "@effect/vitest"
import { Arbitrary, Effect } from "effect"
import * as EventLog from "./testing/EventLog.ts"

describe("generated event logs", () => {
  it.effect("reach every kind of event the folds handle, so the laws are not vacuous", () =>
    Effect.gen(function* () {
      const logs = yield* Arbitrary.sampleEffect(EventLog.arbitrary, { count: 300 })
      const seen = new Set(logs.flatMap((log) => log.map((event) => event.body._tag)))
      const held = logs.some((log) => log.some((event) => event.body._tag === "QueueChanged" && event.body.held))

      assert.includeMembers(
        [...seen],
        [
          "ThreadCreated",
          "MessageSettled",
          "MessagesRetracted",
          "BranchSelected",
          "TurnStarted",
          "PreviewStarted",
          "PreviewStreamed",
          "PreviewDropped",
          "TurnSteered",
          "QueueChanged",
          "TurnEnded",
          "RequestOpened",
          "RequestResolved",
          "RequestWithdrawn",
          "ThreadRetitled",
          "AppContextUpdated",
          "FileUnavailable"
        ]
      )
      assert.isTrue(held)
      assert.isAbove(Math.max(...logs.map((log) => log.length)), 40)
    })
  )
})
