import { assert, describe, it } from "@effect/vitest"
import { Array, Effect, Layer, Option, Schema } from "effect"
import { identity } from "effect/Function"
import * as Conversation from "./Conversation.ts"
import * as Run from "./Run.ts"
import type { GhostBranching } from "./ServerInfo.ts"
import type * as ThreadState from "./ThreadState.ts"
import * as Usage from "./Usage.ts"
import {
  ContractHarness,
  ContractSuite,
  ReferenceBackend,
  ReferenceHandlers,
  ReferenceThread
} from "./testing/index.ts"

const ghostModes: ReadonlyArray<GhostBranching> = ["refused", "full"]

Array.forEach(ghostModes, (ghostBranching) =>
  describe(`reference backend, ghost branching ${ghostBranching}`, () => {
    Array.forEach(ContractSuite.checks, (check) =>
      it.effect(`${check.rule}: ${check.name}`, () =>
        check.run.pipe(Effect.provide(ReferenceHandlers.harness(ghostBranching)))
      )
    )
  })
)

const checkNamed = (name: string) =>
  Option.getOrThrow(Array.findFirst(ContractSuite.checks, (check) => check.name === name))

const violationOf = (input: { readonly name: string; readonly backend: Layer.Layer<ContractHarness> }) =>
  checkNamed(input.name).run.pipe(Effect.provide(input.backend), Effect.flip)

const endTurn = (state: ThreadState.ThreadState): ReferenceThread.Decision =>
  Option.match(ReferenceThread.openTurn(state), {
    onNone: () => identity<ReferenceThread.Draft>,
    onSome: ({ turnId }) =>
      ReferenceThread.push(
        Run.TurnEnded.make({ turnId, outcome: Run.TurnOutcome.cases.Completed.make({}), usage: Usage.empty })
      )
  })

const endsTurnsWithOpenPreviews = Layer.effect(
  ContractHarness,
  Effect.gen(function* () {
    const harness = yield* ContractHarness
    const backend = yield* ReferenceBackend

    return ContractHarness.of({
      ...harness,
      agent: {
        ...harness.agent,
        finishTurn: (threadId) =>
          backend
            .transact({
              threadId,
              origin: ReferenceThread.agentOrigin,
              plan: (state) => Effect.succeed(endTurn(state))
            })
            .pipe(Effect.orDie, Effect.asVoid)
      }
    })
  })
).pipe(Layer.provide(ReferenceHandlers.harness("refused")))

const retractsAnyMessage = Layer.effect(
  ContractHarness,
  Effect.gen(function* () {
    const harness = yield* ContractHarness
    const backend = yield* ReferenceBackend

    return ContractHarness.of({
      ...harness,
      agent: {
        ...harness.agent,
        supersede: (threadId, messageIds) =>
          backend
            .transact({
              threadId,
              origin: ReferenceThread.agentOrigin,
              plan: () =>
                Effect.succeed(
                  Array.match(messageIds, {
                    onEmpty: () => identity<ReferenceThread.Draft>,
                    onNonEmpty: (retracted) =>
                      ReferenceThread.push(
                        Conversation.MessagesRetracted.make({ messageIds: retracted, reason: "superseded" })
                      )
                  })
                )
            })
            .pipe(Effect.orDie, Effect.asVoid)
      }
    })
  })
).pipe(Layer.provide(ReferenceHandlers.harness("refused")))

const isViolationOf = (rule: string) => (error: unknown) =>
  Schema.is(ContractSuite.ContractViolation)(error) && error.rule === rule

describe("the contract suite catches a broken backend", () => {
  it.effect("a turn that ends with its preview still open", () =>
    Effect.gen(function* () {
      const error = yield* violationOf({
        name: "the log keeps the turn, queue and retraction rules",
        backend: endsTurnsWithOpenPreviews
      })
      assert.isTrue(isViolationOf("S5")(error))
    })
  )

  it.effect("a retraction of a message from an earlier turn", () =>
    Effect.gen(function* () {
      const error = yield* violationOf({
        name: "a retraction outside the open turn is dropped",
        backend: retractsAnyMessage
      })
      assert.isTrue(isViolationOf("S9")(error))
    })
  )
})
