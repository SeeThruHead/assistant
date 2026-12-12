import { ContractHarness, ContractSuite } from "@chat-primitives/core/protocol/testing"
import { describe, it } from "@effect/vitest"
import { Effect, Layer } from "effect"
import * as ScriptedAgent from "./testing/ScriptedAgent.ts"
import { ServerUnderTest } from "./testing/ServerUnderTest.ts"

const harness = (serialization: "json" | "ndjson") =>
  Layer.effect(
    ContractHarness,
    Effect.gen(function*() {
      const server = yield* ServerUnderTest
      const client = yield* server.connect(serialization)
      const agent = yield* ScriptedAgent.make({ server })

      return ContractHarness.of({ client, agent, restart: server.restart, reconnect: server.connect(serialization) })
    })
  ).pipe(Layer.provide(ServerUnderTest.layer))

describe.each(["json", "ndjson"] as const)("the chat server over %s keeps the protocol contract", (serialization) => {
  it.each(ContractSuite.checks)("$rule $name", (check) =>
    Effect.runPromise(check.run.pipe(Effect.provide(harness(serialization)), Effect.scoped)), 30_000)
})
