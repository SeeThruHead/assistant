import { assert, describe, it } from "@effect/vitest"
import { ViewTree } from "@sth-pocket/protocol"
import { Context, Effect, Layer, Redacted, Schema, type Scope, Stream } from "effect"
import { SecureRandom } from "effect/crypto"
import { Agent } from "../agent/Agent.ts"
import { ClaudeSdkError } from "../agent/ClaudeSdk.ts"
import { FakeClaudeSdk, sdkMessages } from "../agent/FakeClaudeSdk.ts"
import { ShowView } from "../agent/ShowView.ts"
import { AnswerPart, ToolCallId } from "../answer/AnswerPart.ts"
import { databaseLayer } from "../AssistantLive.ts"
import { AssistantConfig } from "../config/AssistantConfig.ts"
import { ConversationId, SessionId, TurnId } from "../conversation/Conversation.ts"
import { ConversationEvent } from "../conversation/ConversationEvent.ts"
import { ConversationLog } from "../conversation/ConversationLog.ts"
import { TurnHistory } from "../conversation/TurnHistory.ts"
import { ThreadSessions } from "../session/ThreadSessions.ts"
import { Assistant } from "./Assistant.ts"

const testConfig = Layer.succeed(
  AssistantConfig,
  AssistantConfig.of({
    model: "claude-opus-5-5",
    databaseFile: ":memory:",
    workDirectory: "/nonexistent/work",
    claudeConfigDirectory: "/nonexistent/claude",
    ghostHomesDirectory: "/nonexistent/ghosts",
    timeZone: "America/Toronto",
    router: { url: "https://router.test/mcp", token: Redacted.make("router-secret") }
  })
)

const sharedServices = Layer.mergeAll(ConversationLog.layer, FakeClaudeSdk.layer, testConfig).pipe(
  Layer.provideMerge(databaseLayer(":memory:"))
)

const assistantLayer = Assistant.layer.pipe(
  Layer.provide(Agent.layer),
  Layer.provide([ThreadSessions.layer, SecureRandom.layerWebCrypto])
)

const test = <E>(
  name: string,
  body: () => Effect.Effect<void, E, Layer.Success<typeof sharedServices> | Scope.Scope>
) => it.effect(name, () => body().pipe(Effect.provide(sharedServices)))

const startAssistant = Layer.build(assistantLayer).pipe(Effect.map(Context.get(Assistant)))

const conversation = ConversationId.make("chat")

const turn = (id: string, text: string) => ({ id: TurnId.make(id), text })

const eatingOutView = {
  schemaVersion: 1,
  root: {
    _tag: "stack",
    id: "eating-out",
    fallback: "Eating out: $40 left",
    axis: "vertical",
    spacing: 8,
    children: [{ _tag: "keyValue", id: "left", fallback: "Left: $40", rows: [{ key: "Left", value: "$40" }] }]
  }
}

const budgetAnswer = [
  sdkMessages.init("session-1"),
  sdkMessages.textDelta("Checking "),
  sdkMessages.toolUse({ id: "call-1", name: "mcp__router__call_tool", input: { tool: "budget/GetMonth" } }),
  sdkMessages.toolResult({ id: "call-1", isError: false }),
  sdkMessages.toolUse({ id: "call-2", name: ShowView.qualifiedToolName, input: { view: eatingOutView } }),
  sdkMessages.toolResult({ id: "call-2", isError: false }),
  sdkMessages.textDelta("you have $40 left."),
  sdkMessages.success
]

const ask = (assistant: Assistant["Service"], text: { readonly id: string; readonly text: string }) =>
  Stream.runCollect(assistant.ask({ conversation, turn: turn(text.id, text.text) }))

describe("Assistant", () => {
  test("streams text, tool calls and views from one SDK answer, and records them", () =>
    Effect.gen(function*() {
      const sdk = yield* FakeClaudeSdk
      const log = yield* ConversationLog
      const assistant = yield* startAssistant

      yield* sdk.reply([Stream.fromIterable(budgetAnswer)])

      const parts = yield* ask(assistant, { id: "t1", text: "budget for eating out?" })

      assert.deepStrictEqual(parts, [
        AnswerPart.cases.TextDelta.make({ text: "Checking " }),
        AnswerPart.cases.ToolCallStarted.make({
          callId: ToolCallId.make("call-1"),
          name: "router call_tool",
          summary: "budget/GetMonth"
        }),
        AnswerPart.cases.ToolCallFinished.make({ callId: ToolCallId.make("call-1"), name: "router call_tool", status: "ok" }),
        AnswerPart.cases.ViewShown.make({ view: Schema.decodeUnknownSync(ViewTree.View)(eatingOutView) }),
        AnswerPart.cases.TextDelta.make({ text: "you have $40 left." })
      ])

      const history = yield* log.historyOf(TurnId.make("t1"))

      assert.isTrue(TurnHistory.$is("Answered")(history))
    }))

  test("gives the SDK the router token in a header sent over stdin, never resuming a first turn", () =>
    Effect.gen(function*() {
      const sdk = yield* FakeClaudeSdk
      const assistant = yield* startAssistant

      yield* sdk.reply([Stream.fromIterable(budgetAnswer)])
      yield* ask(assistant, { id: "t1", text: "hello" })

      const [request] = yield* sdk.requests
      const router = request?.options.mcpServers?.router

      assert.deepStrictEqual(router, {
        type: "http",
        url: "https://router.test/mcp",
        headers: { Authorization: "Bearer router-secret" }
      })
      assert.strictEqual(request?.options.mcpServersDelivery, "initialize")
      assert.strictEqual(request?.options.permissionMode, "default")
      assert.notInclude(request?.options.allowedTools ?? [], "mcp__router")
      assert.strictEqual(request?.options.model, "claude-opus-5-5")
      assert.isUndefined(request?.options.resume)
    }))

  test("lets router calls through canUseTool with no one to ask, and refuses anything else", () =>
    Effect.gen(function*() {
      const sdk = yield* FakeClaudeSdk
      const assistant = yield* startAssistant

      yield* sdk.reply([Stream.fromIterable(budgetAnswer)])
      yield* ask(assistant, { id: "t1", text: "hello" })

      const [request] = yield* sdk.requests
      const canUseTool = yield* Effect.fromNullishOr(request?.options.canUseTool)
      const decisionFor = (toolName: string) =>
        Effect.promise(() =>
          canUseTool(toolName, { tool: "budget/GetMonth" }, {
            signal: new AbortController().signal,
            toolUseID: "call-9",
            requestId: "request-9"
          })
        )

      const routerCall = yield* decisionFor("mcp__router__call_tool")
      const webFetch = yield* decisionFor("WebFetch")

      assert.deepStrictEqual(routerCall, { behavior: "allow" })
      assert.strictEqual(webFetch?.behavior, "deny")
    }))

  test("sends the conversation's next turn into the SDK session that is already open", () =>
    Effect.gen(function*() {
      const sdk = yield* FakeClaudeSdk
      const assistant = yield* startAssistant

      yield* sdk.reply([Stream.fromIterable(budgetAnswer), Stream.make(sdkMessages.textDelta("Sure."), sdkMessages.success)])
      yield* ask(assistant, { id: "t1", text: "budget?" })

      const second = yield* ask(assistant, { id: "t2", text: "and last month?" })
      const requests = yield* sdk.requests
      const opened = yield* sdk.opened

      assert.deepStrictEqual(second, [AnswerPart.cases.TextDelta.make({ text: "Sure." })])
      assert.deepStrictEqual(requests.map((request) => request.prompt), ["budget?", "and last month?"])
      assert.strictEqual(opened.length, 1)
    }))

  test("replays an answered turn from the log instead of asking again", () =>
    Effect.gen(function*() {
      const sdk = yield* FakeClaudeSdk
      const assistant = yield* startAssistant

      yield* sdk.reply([Stream.fromIterable(budgetAnswer)])

      const first = yield* ask(assistant, { id: "t1", text: "budget?" })
      const again = yield* ask(assistant, { id: "t1", text: "budget?" })
      const requests = yield* sdk.requests

      assert.deepStrictEqual(again, first)
      assert.strictEqual(requests.length, 1)
    }))

  test("after a restart, re-runs a turn left unfinished and resumes its session", () =>
    Effect.gen(function*() {
      const sdk = yield* FakeClaudeSdk
      const log = yield* ConversationLog

      yield* log.append({
        conversation,
        event: ConversationEvent.cases.SessionStarted.make({ sessionId: SessionId.make("session-before-restart") })
      })
      yield* log.append({ conversation, event: ConversationEvent.cases.TurnAsked.make({ turn: turn("t9", "remind me") }) })

      yield* sdk.reply([Stream.make(sdkMessages.textDelta("Done."), sdkMessages.success)])

      const assistant = yield* startAssistant

      yield* assistant.resumeUnfinished

      const [request] = yield* sdk.requests
      const history = yield* log.historyOf(TurnId.make("t9"))

      assert.strictEqual(request?.prompt, "remind me")
      assert.strictEqual(request?.options.resume, "session-before-restart")
      assert.isTrue(TurnHistory.$is("Answered")(history))
    }))

  test("turns an SDK failure into a Failed part, and asks again when the turn is retried", () =>
    Effect.gen(function*() {
      const sdk = yield* FakeClaudeSdk
      const assistant = yield* startAssistant

      yield* sdk.reply([
        Stream.fail(new ClaudeSdkError({ cause: "socket closed" })),
        Stream.make(sdkMessages.textDelta("Here it is."), sdkMessages.success)
      ])

      const failed = yield* ask(assistant, { id: "t1", text: "budget?" })
      const retried = yield* ask(assistant, { id: "t1", text: "budget?" })

      assert.deepStrictEqual(failed, [
        AnswerPart.cases.Failed.make({ message: "The Claude Agent SDK failed: socket closed" })
      ])
      assert.deepStrictEqual(retried, [AnswerPart.cases.TextDelta.make({ text: "Here it is." })])

      const opened = yield* sdk.opened

      assert.strictEqual(opened.length, 2)
    }))

  test("reports an error result from the agent as a Failed part", () =>
    Effect.gen(function*() {
      const sdk = yield* FakeClaudeSdk
      const assistant = yield* startAssistant

      yield* sdk.reply([Stream.make(sdkMessages.init("s"), sdkMessages.failure("max turns reached"))])

      const parts = yield* ask(assistant, { id: "t1", text: "budget?" })

      assert.deepStrictEqual(parts, [AnswerPart.cases.Failed.make({ message: "max turns reached" })])
    }))

  test("shows a show_view call that does not match the schema as a failed tool call", () =>
    Effect.gen(function*() {
      const sdk = yield* FakeClaudeSdk
      const assistant = yield* startAssistant

      yield* sdk.reply([Stream.make(
        sdkMessages.toolUse({ id: "v1", name: ShowView.qualifiedToolName, input: { view: { root: { _tag: "nope" } } } }),
        sdkMessages.toolResult({ id: "v1", isError: true }),
        sdkMessages.success
      )])

      const parts = yield* ask(assistant, { id: "t1", text: "show me" })

      assert.deepStrictEqual(parts, [
        AnswerPart.cases.ToolCallStarted.make({ callId: ToolCallId.make("v1"), name: "pocket show_view", summary: "" }),
        AnswerPart.cases.ToolCallFinished.make({ callId: ToolCallId.make("v1"), name: "pocket show_view", status: "error" })
      ])
    }))
})

