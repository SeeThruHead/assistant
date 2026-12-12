import type { Options, SDKUserMessage } from "@anthropic-ai/claude-agent-sdk"
import {
  type Cause,
  Context,
  Effect,
  Exit,
  HashMap,
  Layer,
  Option,
  Queue,
  Ref,
  Schema,
  Scope,
  Stream,
  SynchronizedRef
} from "effect"
import type { LazyArg } from "effect/Function"
import { ClaudeSdk, ClaudeSdkError } from "../agent/ClaudeSdk.ts"
import { SessionId } from "../conversation/Conversation.ts"
import { type Anchor, MessageId, type ThreadId, TranscriptUuid } from "../thread/Thread.ts"
import { SdkCallbacks } from "./SdkCallbacks.ts"
import { SessionRequests } from "./SessionRequests.ts"
import { resumeOptions, type SessionStart } from "./SessionStart.ts"

export const SessionPrompt = Schema.Struct({
  message: MessageId,
  text: Schema.NonEmptyString
})

export type SessionPrompt = typeof SessionPrompt.Type

type ThreadSession = Effect.Success<ReturnType<ThreadSessions["Service"]["session"]>>

type OpenSession = {
  readonly session: ThreadSession
  readonly ended: Ref.Ref<boolean>
  readonly scope: Scope.Closeable
}

type SessionRequest = Parameters<ThreadSessions["Service"]["session"]>[0]

const ResultFrame = Schema.Struct({ type: Schema.Literal("result") })

const endsTurn = Schema.is(ResultFrame)

const TranscriptFrame = Schema.Struct({
  type: Schema.Literals(["user", "assistant"]),
  session_id: SessionId,
  uuid: TranscriptUuid
})

const decodeTranscriptFrame = Schema.decodeUnknownOption(TranscriptFrame)

const anchorOf = (frame: unknown): Option.Option<Anchor> =>
  Option.map(decodeTranscriptFrame(frame), ({ session_id, uuid }) => ({ session: session_id, entry: uuid }))

const InterruptReceipt = Schema.UndefinedOr(Schema.Struct({ still_queued: Schema.Array(MessageId) }))

const decodeInterruptReceipt = Schema.decodeUnknownEffect(InterruptReceipt)

const userMessage = (prompt: SessionPrompt): SDKUserMessage => ({
  type: "user",
  message: { role: "user", content: prompt.text },
  parent_tool_use_id: null,
  uuid: prompt.message
})

const steeringMessage = (prompt: SessionPrompt): SDKUserMessage => ({ ...userMessage(prompt), priority: "next" })

export class ThreadSessions extends Context.Service<ThreadSessions, {
  session(request: {
    readonly thread: ThreadId
    readonly start: SessionStart
    readonly newSessionOptions: LazyArg<Options>
  }): Effect.Effect<{
    turn(prompt: SessionPrompt): Stream.Stream<unknown, ClaudeSdkError>
    steer(prompt: SessionPrompt): Effect.Effect<void, ClaudeSdkError>
    readonly interrupt: Effect.Effect<ReadonlyArray<MessageId>, ClaudeSdkError>
    readonly anchor: Effect.Effect<Option.Option<Anchor>>
  }>
}>()("sth-pocket/assistant/session/ThreadSessions") {
  static readonly layer = Layer.effect(
    ThreadSessions,
    Effect.gen(function*() {
      const sdk = yield* ClaudeSdk
      const requests = yield* SessionRequests
      const context = yield* Effect.context<never>()
      const sessionsScope = yield* Effect.scope
      const openSessions = yield* SynchronizedRef.make(HashMap.empty<ThreadId, OpenSession>())

      const openSession = Effect.fnUntraced(function*(request: SessionRequest) {
        const input = yield* Queue.unbounded<SDKUserMessage>()
        const frames = yield* Queue.unbounded<unknown, ClaudeSdkError | Cause.Done>()
        const ended = yield* Ref.make(false)
        const latestAnchor = yield* Ref.make(Option.none<Anchor>())

        const running = yield* sdk.open({
          input: Stream.fromQueue(input),
          options: {
            ...request.newSessionOptions(),
            ...resumeOptions(request.start),
            ...SdkCallbacks.of({ thread: request.thread, requests, context })
          }
        })

        const recordAnchor = (frame: unknown) =>
          Option.match(anchorOf(frame), {
            onNone: () => Effect.void,
            onSome: (anchor) => Ref.set(latestAnchor, Option.some(anchor))
          })

        const relay = Effect.gen(function*() {
          const exit = yield* running.output.pipe(
            Stream.tap(recordAnchor),
            Stream.runForEach((frame) => Queue.offer(frames, frame)),
            Effect.exit
          )

          yield* Ref.set(ended, true)

          yield* Exit.match(exit, {
            onSuccess: () => Queue.end(frames),
            onFailure: (cause) => Queue.failCause(frames, cause)
          })
        })

        yield* Effect.forkScoped(relay)

        const turn = (prompt: SessionPrompt) =>
          Stream.unwrap(Effect.as(
            Queue.offer(input, userMessage(prompt)),
            Stream.fromQueue(frames).pipe(Stream.takeUntil(endsTurn))
          ))

        const steer = (prompt: SessionPrompt) => running.streamInput([steeringMessage(prompt)])

        const interrupt = Effect.gen(function*() {
          const response = yield* running.interrupt
          const receipt = yield* decodeInterruptReceipt(response).pipe(
            Effect.mapError((cause) => new ClaudeSdkError({ cause }))
          )

          return receipt?.still_queued ?? []
        })

        return { session: { turn, steer, interrupt, anchor: Ref.get(latestAnchor) }, ended }
      })

      const liveSession = Effect.fnUntraced(function*(found: Option.Option<OpenSession>) {
        if (Option.isNone(found)) return Option.none<OpenSession>()

        const ended = yield* Ref.get(found.value.ended)

        return ended ? Option.none<OpenSession>() : found
      })

      const replaceSession = Effect.fnUntraced(function*(
        sessions: HashMap.HashMap<ThreadId, OpenSession>,
        request: SessionRequest
      ) {
        yield* Option.match(HashMap.get(sessions, request.thread), {
          onNone: () => Effect.void,
          onSome: (stale) => Scope.close(stale.scope, Exit.void)
        })

        const scope = yield* Scope.fork(sessionsScope)
        const opened = yield* openSession(request).pipe(Scope.provide(scope))

        return [opened.session, HashMap.set(sessions, request.thread, { ...opened, scope })] as const
      })

      const reuseOrOpen = Effect.fnUntraced(function*(
        sessions: HashMap.HashMap<ThreadId, OpenSession>,
        request: SessionRequest
      ) {
        const live = yield* liveSession(HashMap.get(sessions, request.thread))

        return yield* Option.match(live, {
          onNone: () => replaceSession(sessions, request),
          onSome: (open) => Effect.succeed([open.session, sessions] as const)
        })
      })

      const session = Effect.fn("ThreadSessions.session")(function*(request: SessionRequest) {
        return yield* SynchronizedRef.modifyEffect(openSessions, (sessions) => reuseOrOpen(sessions, request))
      })

      return ThreadSessions.of({ session })
    })
  )
}
