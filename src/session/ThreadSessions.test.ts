import { assert, describe, it } from "@effect/vitest"
import { Context, Deferred, Effect, Fiber, Layer, Option, type Scope, Stream } from "effect"
import type { ClaudeSdk } from "../agent/ClaudeSdk.ts"
import { FakeClaudeSdk, sdkMessages } from "../agent/FakeClaudeSdk.ts"
import { SessionId } from "../conversation/Conversation.ts"
import { MessageId, ThreadId, TranscriptUuid } from "../thread/Thread.ts"
import { type PermissionRequest, PermissionDecision, SessionRequests } from "./SessionRequests.ts"
import { SessionStart } from "./SessionStart.ts"
import { ThreadSessions } from "./ThreadSessions.ts"

const test = <A, E>(name: string, body: () => Effect.Effect<A, E, FakeClaudeSdk | ClaudeSdk | Scope.Scope>) =>
  it.effect(name, () => body().pipe(Effect.provide(FakeClaudeSdk.layer)))

const thread = ThreadId.make("thread-1")

const firstMessage = MessageId.make("6f1f3c52-55b8-4d3c-9d0a-0b8f3f6f8c01")

const steeredMessage = MessageId.make("6f1f3c52-55b8-4d3c-9d0a-0b8f3f6f8c02")

const anchor = { session: SessionId.make("session-1"), entry: TranscriptUuid.make("entry-7") }

const sessionsWith = (requests: SessionRequests["Service"]) =>
  Layer.build(ThreadSessions.layer.pipe(Layer.provide(Layer.succeed(SessionRequests, requests)))).pipe(
    Effect.map(Context.get(ThreadSessions))
  )

const refusingSessions = sessionsWith({
  permission: () => Effect.succeed(PermissionDecision.cases.Deny.make({ message: "no", interrupt: false })),
  elicitation: () => Effect.never
})

const openOn = (sessions: ThreadSessions["Service"], start: SessionStart) =>
  sessions.session({ thread, start, newSessionOptions: () => ({ model: "claude-opus-5-5" }) })

const firstOpenedOptions = Effect.gen(function*() {
  const sdk = yield* FakeClaudeSdk
  const opened = yield* sdk.opened

  return yield* Effect.fromNullishOr(opened[0])
})

const askPermission = (signal: AbortSignal) =>
  Effect.gen(function*() {
    const options = yield* firstOpenedOptions
    const canUseTool = yield* Effect.fromNullishOr(options.canUseTool)

    return yield* Effect.promise(() => canUseTool("Bash", { command: "ls" }, { signal, suggestions: [], toolUseID: "call-1", requestId: "request-1" }))
  })

describe("ThreadSessions", () => {
  test("sends each turn with its message uuid and remembers the last transcript entry as the anchor", () =>
    Effect.gen(function*() {
      const sdk = yield* FakeClaudeSdk
      const sessions = yield* refusingSessions

      yield* sdk.reply([Stream.make(
        sdkMessages.init("session-1"),
        sdkMessages.assistantText({ sessionId: "session-1", uuid: "entry-7", text: "Hi." }),
        sdkMessages.success
      )])

      const session = yield* openOn(sessions, SessionStart.cases.Fresh.make({}))
      const frames = yield* Stream.runCollect(session.turn({ message: firstMessage, text: "hello" }))
      const [request] = yield* sdk.requests
      const latest = yield* session.anchor

      assert.strictEqual(frames.length, 3)
      assert.strictEqual(request?.uuid, firstMessage)
      assert.deepStrictEqual(latest, Option.some(anchor))
    }))

  test("steers with priority next and reports the messages an interrupt leaves queued", () =>
    Effect.gen(function*() {
      const sdk = yield* FakeClaudeSdk
      const sessions = yield* refusingSessions
      const session = yield* openOn(sessions, SessionStart.cases.Fresh.make({}))

      yield* session.steer({ message: steeredMessage, text: "actually, only groceries" })
      yield* sdk.stillQueuedOnInterrupt([steeredMessage])

      const stillQueued = yield* session.interrupt
      const [steer] = yield* sdk.steered

      assert.strictEqual(steer?.priority, "next")
      assert.strictEqual(steer?.uuid, steeredMessage)
      assert.deepStrictEqual(stillQueued, [steeredMessage])
    }))

  test("forks from an anchor by resuming at its transcript entry into a new session", () =>
    Effect.gen(function*() {
      const sessions = yield* refusingSessions

      yield* openOn(sessions, SessionStart.cases.Fork.make({ anchor }))

      const options = yield* firstOpenedOptions

      assert.strictEqual(options.resume, "session-1")
      assert.strictEqual(options.resumeSessionAt, "entry-7")
      assert.isTrue(options.forkSession)
    }))

  test("keeps a permission request open until it is answered", () =>
    Effect.gen(function*() {
      const asked = yield* Deferred.make<PermissionRequest>()
      const answer = yield* Deferred.make<PermissionDecision>()
      const sessions = yield* sessionsWith({
        permission: (request) => Effect.andThen(Deferred.succeed(asked, request), Deferred.await(answer)),
        elicitation: () => Effect.never
      })

      yield* openOn(sessions, SessionStart.cases.Fresh.make({}))

      const pending = yield* Effect.forkChild(askPermission(new AbortController().signal))
      const request = yield* Deferred.await(asked)

      yield* Deferred.succeed(answer, PermissionDecision.cases.AllowOnce.make({}))

      const result = yield* Fiber.join(pending)

      assert.strictEqual(request.thread, thread)
      assert.strictEqual(request.toolName, "Bash")
      assert.strictEqual(request.toolUseId, "call-1")
      assert.deepStrictEqual(result, { behavior: "allow" })
    }))

  test("withdraws a permission request when the SDK aborts it", () =>
    Effect.gen(function*() {
      const asked = yield* Deferred.make<void>()
      const withdrawn = yield* Deferred.make<void>()
      const sessions = yield* sessionsWith({
        permission: () =>
          Effect.andThen(Deferred.succeed(asked, undefined), Effect.never).pipe(
            Effect.onInterrupt(() => Deferred.succeed(withdrawn, undefined))
          ),
        elicitation: () => Effect.never
      })

      yield* openOn(sessions, SessionStart.cases.Fresh.make({}))

      const abort = new AbortController()
      const pending = yield* Effect.forkChild(askPermission(abort.signal))

      yield* Deferred.await(asked)
      yield* Effect.sync(() => abort.abort())

      const result = yield* Fiber.join(pending)

      yield* Deferred.await(withdrawn)

      assert.deepStrictEqual(result, { behavior: "deny", message: "The request was withdrawn." })
    }))
})
