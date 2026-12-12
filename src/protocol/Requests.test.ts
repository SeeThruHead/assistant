import { assert, describe, it } from "@effect/vitest"
import { Arbitrary, Array, Option, Record, Schema } from "effect"
import { ChoiceId, RequestId, ToolCallId, TurnId } from "./Ids.ts"
import { Processing } from "./Processing.ts"
import * as Requests from "./Requests.ts"
import * as Reference from "./testing/ReferenceThread.ts"

const requestId = RequestId.make("request-1")

const turnId = TurnId.make("turn-1")

const fromTurn = Requests.RequestOrigin.cases.Turn.make({ turnId })

const plan = Requests.RequestBody.cases.Plan.make({ plan: "the plan", editable: true })

const opened = (origin: Requests.RequestOrigin, body: Requests.RequestBody) =>
  Requests.RequestOpened.make({
    request: {
      id: requestId,
      origin,
      anchor: { messageId: null, toolCallId: null },
      openedAt: Reference.instantAt(1),
      channels: ["screen"],
      mayNotRespond: [],
      body
    }
  })

const Closing = Schema.Union([
  Schema.TaggedStruct("Resolve", { resolution: Requests.Resolution }),
  Schema.TaggedStruct("Withdraw", { reason: Requests.WithdrawReason })
]).pipe(Schema.toTaggedUnion("_tag"))

const closingEvent = Closing.match({
  Resolve: ({ resolution }) => Requests.RequestResolved.make({ requestId, resolution }),
  Withdraw: ({ reason }) => Requests.RequestWithdrawn.make({ requestId, reason })
})

const statusAfter = Closing.match({
  Resolve: ({ resolution }) => Requests.RequestStatus.cases.Resolved.make({ resolution }),
  Withdraw: ({ reason }) => Requests.RequestStatus.cases.Withdrawn.make({ reason })
})

const provider = Processing.cases.Device.make({})

const bodies: Readonly<Record<Requests.RequestBody["_tag"], Requests.RequestBody>> = {
  Permission: Reference.permissionBody,
  Question: Requests.RequestBody.cases.Question.make({
    questions: [{ id: "q", prompt: "Which?", options: [], multiSelect: false, allowFreeText: true }]
  }),
  Plan: plan,
  Form: Requests.RequestBody.cases.Form.make({ message: "Fill it in", schema: {} }),
  SignIn: Requests.RequestBody.cases.SignIn.make({ message: "Sign in", url: "https://example.com" }),
  Secret: Requests.RequestBody.cases.Secret.make({ label: "Token", reason: "to call the API" }),
  RouteChange: Requests.RequestBody.cases.RouteChange.make({
    from: provider,
    to: provider,
    floor: "device",
    reason: "the model is down"
  })
}

const responses: Readonly<Record<Requests.RequestResponse["_tag"], Requests.RequestResponse>> = {
  Allow: Requests.RequestResponse.cases.Allow.make({ remember: null }),
  Deny: Requests.RequestResponse.cases.Deny.make({ interrupt: false }),
  Answer: Requests.RequestResponse.cases.Answer.make({ answers: {} }),
  PlanAccepted: Requests.RequestResponse.cases.PlanAccepted.make({}),
  PlanRejected: Requests.RequestResponse.cases.PlanRejected.make({}),
  FormSubmitted: Requests.RequestResponse.cases.FormSubmitted.make({ values: {} }),
  Declined: Requests.RequestResponse.cases.Declined.make({})
}

describe("Requests", () => {
  it.prop(
    "F8: a request leaves Open once; every later resolution or withdrawal is ignored",
    [Arbitrary.array(Arbitrary.schema(Closing), { minLength: 1 })],
    ([closings]) => {
      const state = Array.reduce(
        closings.map(closingEvent),
        Requests.apply(Requests.empty, opened(fromTurn, plan)),
        Requests.apply
      )

      assert.deepStrictEqual(
        Option.map(Record.get(state.entries, requestId), (entry) => entry.status),
        Option.map(Array.head(closings), statusAfter)
      )
    }
  )

  it("ignores a second open of the same id and a close of an unknown id", () => {
    const once = Requests.apply(Requests.empty, opened(fromTurn, plan))

    assert.deepStrictEqual(Requests.apply(once, opened(fromTurn, bodies.Secret)), once)
    assert.deepStrictEqual(
      Requests.apply(Requests.empty, Requests.RequestWithdrawn.make({ requestId, reason: "expired" })),
      Requests.empty
    )
  })

  it("counts only the open requests a turn raised as that turn's", () => {
    const app = Requests.RequestOrigin.cases.App.make({ toolCallId: ToolCallId.make("app-call"), serverName: "budget" })
    const child = Requests.RequestOrigin.cases.Child.make({ childThreadId: Reference.childThread, turnId })
    const withTurn = Requests.apply(Requests.empty, opened(fromTurn, plan))

    assert.deepStrictEqual(Requests.openFromTurn(withTurn, turnId), [requestId])
    assert.deepStrictEqual(Requests.openFromTurn(withTurn, TurnId.make("another-turn")), [])
    assert.deepStrictEqual(Requests.openFromTurn(Requests.apply(Requests.empty, opened(app, plan)), turnId), [])
    assert.deepStrictEqual(Requests.openFromTurn(Requests.apply(Requests.empty, opened(child, plan)), turnId), [])
  })

  it.each([
    ["Permission", ["Allow", "Deny"]],
    ["Question", ["Answer", "Declined"]],
    ["Plan", ["PlanAccepted", "PlanRejected"]],
    ["Form", ["FormSubmitted", "Declined"]],
    ["SignIn", ["Declined"]],
    ["Secret", ["Declined"]],
    ["RouteChange", ["Allow", "Deny"]]
  ] as const)("a %s request takes exactly %j", (kind, accepted) => {
    const takes = Record.keys(responses).filter((tag) => Requests.accepts(bodies[kind], responses[tag]))

    assert.deepStrictEqual(takes.toSorted(), [...accepted].toSorted())
  })

  it("refuses a remembered choice on a route change, which is never a lasting grant", () => {
    const remembered = Requests.RequestResponse.cases.Allow.make({ remember: ChoiceId.make("always") })

    assert.isFalse(Requests.accepts(bodies.RouteChange, remembered))
    assert.isTrue(Requests.accepts(bodies.Permission, remembered))
  })
})
