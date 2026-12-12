import { Ids, MessagePart, ThreadId } from "@chat-primitives/core/protocol"
import { assert, describe, it } from "@effect/vitest"
import { Array, Context, Deferred, Effect, Fiber, Layer, Option, Queue, type Scope, Stream } from "effect"
import type { ClaudeSdk } from "../agent/ClaudeSdk.ts"
import { FakeClaudeSdk, sdkMessages } from "../agent/FakeClaudeSdk.ts"
import { SessionId } from "../conversation/Conversation.ts"
import { TranscriptUuid } from "../thread/Thread.ts"
import { type PermissionRequest, PermissionDecision } from "./SessionRequests.ts"
import { SessionStart } from "./SessionStart.ts"
import { ThreadSessions } from "./ThreadSessions.ts"

const test = <A, E>(name: string, body: () => Effect.Effect<A, E, FakeClaudeSdk | ClaudeSdk | Scope.Scope>) =>
  it.effect(name, () => body().pipe(Effect.provide(FakeClaudeSdk.layer)))

const threadId = ThreadId.PersistentThreadId.make("thread-1")

const firstMessage = Ids.ClientMessageId.make("6f1f3c52-55b8-4d3c-9d0a-0b8f3f6f8c01")

const secondMessage = Ids.ClientMessageId.make("6f1f3c52-55b8-4d3c-9d0a-0b8f3f6f8c03")

const steeredMessage = Ids.ClientMessageId.make("6f1f3c52-55b8-4d3c-9d0a-0b8f3f6f8c02")

const anchor = { session: SessionId.make("session-1"), entry: TranscriptUuid.make("entry-7") }

const [TextPart] = MessagePart.UserPart.members

const saying = (message: typeof Ids.ClientMessageId.Type, text: string) => ({ message, parts: [TextPart.make({ type: "text", text })] as const })

const refusing = {
  permission: () => Effect.succeed(PermissionDecision.cases.Deny.make({ message: "no", interrupt: false })),
  elicitation: () => Effect.never
}

const startSessions = Layer.build(ThreadSessions.layer).pipe(Effect.map(Context.get(ThreadSessions)))

const openOn = (
  sessions: ThreadSessions["Service"],
  opening: { readonly start: SessionStart; readonly requests?: Parameters<ThreadSessions["Service"]["session"]>[0]["requests"] }
) =>
  sessions.session({
    threadId,
    start: opening.start,
    newSessionOptions: () => ({ model: "claude-opus-5-5" }),
    environment: {},
    requests: opening.requests ?? refusing
  })

const fresh = SessionStart.cases.Fresh.make({})

const firstOpenedOptions = Effect.gen(function*() {
  const sdk = yield* FakeClaudeSdk
  const opened = yield* sdk.opened

  return yield* Effect.fromNullishOr(opened[0])
})

const askPermission = (signal: AbortSignal) =>
  Effect.gen(function*() {
    const options = yield* firstOpenedOptions
    const canUseTool = yield* Effect.fromNullishOr(options.canUseTool)

    return yield* Effect.promise(() =>
      canUseTool("Bash", { command: "ls" }, { signal, suggestions: [], toolUseID: "call-1", requestId: "request-1" })
    )
  })

describe("ThreadSessions", () => {
  test("sends each turn as its message uuid and parts, and remembers the last transcript entry as the anchor", () =>
    Effect.gen(function*() {
      const sdk = yield* FakeClaudeSdk
      const sessions = yield* startSessions

      yield* sdk.reply([Stream.make(
        sdkMessages.init("session-1"),
        sdkMessages.assistantText({ sessionId: "session-1", uuid: "entry-7", text: "Hi." }),
        sdkMessages.success
      )])

      const session = yield* openOn(sessions, { start: fresh })
      const frames = yield* Stream.runCollect(session.turn(saying(firstMessage, "hello")))
      const [request] = yield* sdk.requests
      const latest = yield* session.anchor

      assert.strictEqual(frames.length, 3)
      assert.strictEqual(request?.uuid, firstMessage)
      assert.strictEqual(request?.prompt, "hello")
      assert.deepStrictEqual(latest, Option.some(anchor))
    }))

  test("hands a second turn to the SDK only once the first has ended", () =>
    Effect.gen(function*() {
      const sdk = yield* FakeClaudeSdk
      const sessions = yield* startSessions
      const firstReply = yield* Queue.unbounded<unknown>()

      yield* sdk.reply([
        Stream.fromQueue(firstReply).pipe(Stream.takeUntil((frame) => frame === sdkMessages.success)),
        Stream.make(sdkMessages.success)
      ])

      const session = yield* openOn(sessions, { start: fresh })
      const firstStarted = yield* Deferred.make<void>()
      const first = yield* Effect.forkChild(Stream.runCollect(
        session.turn(saying(firstMessage, "one")).pipe(Stream.tap(() => Deferred.succeed(firstStarted, undefined)))
      ))

      yield* Queue.offer(firstReply, sdkMessages.init("session-1"))
      yield* Deferred.await(firstStarted)

      const second = yield* Effect.forkChild(Stream.runCollect(session.turn(saying(secondMessage, "two"))))

      yield* Effect.replicateEffect(Effect.yieldNow, 20, { discard: true })

      const whileRunning = yield* sdk.requests

      yield* Queue.offer(firstReply, sdkMessages.success)
      const firstFrames = yield* Fiber.join(first)
      const secondFrames = yield* Fiber.join(second)

      const afterwards = yield* sdk.requests

      assert.deepStrictEqual(Array.map(whileRunning, (sent) => sent.prompt), ["one"])
      assert.deepStrictEqual(Array.map(afterwards, (sent) => sent.prompt), ["one", "two"])
      assert.deepStrictEqual(firstFrames, [sdkMessages.init("session-1"), sdkMessages.success])
      assert.deepStrictEqual(secondFrames, [sdkMessages.success])
    }))

  test("steers with priority next and keeps only client message ids from an interrupt receipt", () =>
    Effect.gen(function*() {
      const sdk = yield* FakeClaudeSdk
      const sessions = yield* startSessions
      const session = yield* openOn(sessions, { start: fresh })

      yield* session.steer(saying(steeredMessage, "actually, only groceries"))
      yield* sdk.stillQueuedOnInterrupt([steeredMessage, "cron-trigger"])

      const stillQueued = yield* session.interrupt
      const [steer] = yield* sdk.steered

      assert.strictEqual(steer?.priority, "next")
      assert.strictEqual<string | undefined>(steer?.uuid, steeredMessage)
      assert.deepStrictEqual(stillQueued, [steeredMessage])
    }))

  test("forks from an anchor at the kept turn's last entry and declares the turn it drops", () =>
    Effect.gen(function*() {
      const sessions = yield* startSessions

      yield* openOn(sessions, { start: SessionStart.cases.Fork.make({ anchor, dropsTurn: firstMessage }) })

      const options = yield* firstOpenedOptions

      assert.strictEqual(options.resume, "session-1")
      assert.strictEqual(options.resumeSessionAt, "entry-7")
      assert.strictEqual<string | undefined>(options.resumeDropsTurn, firstMessage)
      assert.isTrue(options.forkSession)
    }))

  test("keeps a permission request open until it is answered", () =>
    Effect.gen(function*() {
      const asked = yield* Deferred.make<PermissionRequest>()
      const answer = yield* Deferred.make<PermissionDecision>()
      const sessions = yield* startSessions

      yield* openOn(sessions, {
        start: fresh,
        requests: {
          permission: (request) => Effect.andThen(Deferred.succeed(asked, request), Deferred.await(answer)),
          elicitation: () => Effect.never
        }
      })

      const pending = yield* Effect.forkChild(askPermission(new AbortController().signal))
      const request = yield* Deferred.await(asked)

      yield* Deferred.succeed(answer, PermissionDecision.cases.Allow.make({}))

      const result = yield* Fiber.join(pending)

      assert.strictEqual(request.threadId, threadId)
      assert.strictEqual(request.toolName, "Bash")
      assert.strictEqual(request.toolCallId, "call-1")
      assert.deepStrictEqual(result, { behavior: "allow" })
    }))

  test("withdraws a permission request when the SDK aborts it", () =>
    Effect.gen(function*() {
      const asked = yield* Deferred.make<void>()
      const withdrawn = yield* Deferred.make<void>()
      const sessions = yield* startSessions

      yield* openOn(sessions, {
        start: fresh,
        requests: {
          permission: () =>
            Effect.andThen(Deferred.succeed(asked, undefined), Effect.never).pipe(
              Effect.onInterrupt(() => Deferred.succeed(withdrawn, undefined))
            ),
          elicitation: () => Effect.never
        }
      })

      const abort = new AbortController()
      const pending = yield* Effect.forkChild(askPermission(abort.signal))

      yield* Deferred.await(asked)
      yield* Effect.sync(() => abort.abort())

      const result = yield* Fiber.join(pending)

      yield* Deferred.await(withdrawn)

      assert.deepStrictEqual(result, { behavior: "deny", message: "The request was withdrawn." })
    }))
})
