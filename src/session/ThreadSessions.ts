import { Ids, MessagePart, ThreadId } from "@chat-primitives/core/protocol"
import type { Options, SDKUserMessage } from "@anthropic-ai/claude-agent-sdk"
import {
  Array,
  type Cause,
  Context,
  Effect,
  Exit,
  HashMap,
  Layer,
  Match,
  Option,
  Queue,
  Ref,
  Schema,
  Scope,
  Semaphore,
  Stream,
  SynchronizedRef
} from "effect"
import type { LazyArg } from "effect/Function"
import { ClaudeSdk, ClaudeSdkError } from "../agent/ClaudeSdk.ts"
import { SessionId } from "../conversation/Conversation.ts"
import { type Anchor, TranscriptUuid } from "../thread/Thread.ts"
import { SdkCallbacks } from "./SdkCallbacks.ts"
import type { ElicitationDecision, ElicitationRequest, PermissionDecision, PermissionRequest } from "./SessionRequests.ts"
import { resumeOptions, type SessionStart } from "./SessionStart.ts"

export const SessionPrompt = Schema.Struct({
  message: Ids.ClientMessageId,
  parts: Schema.NonEmptyArray(MessagePart.UserPart),
  appContext: Schema.optional(Schema.Array(Schema.Struct({
    toolCallId: Ids.ToolCallId,
    serverName: Schema.String,
    content: Schema.Array(Schema.Unknown)
  })))
})

export type SessionPrompt = typeof SessionPrompt.Type

type ThreadSession = Effect.Success<ReturnType<ThreadSessions["Service"]["session"]>>

type OpenSession = {
  readonly session: ThreadSession
  readonly ended: Ref.Ref<boolean>
  readonly scope: Scope.Closeable
}

type SessionRequest = Parameters<ThreadSessions["Service"]["session"]>[0]

type ContentBlockParam = Exclude<SDKUserMessage["message"]["content"], string>[number]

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

const InterruptReceipt = Schema.UndefinedOr(Schema.Struct({ still_queued: Schema.Array(Schema.String) }))

const decodeInterruptReceipt = Schema.decodeUnknownEffect(InterruptReceipt)

const decodeClientMessageId = Schema.decodeUnknownOption(Ids.ClientMessageId)

const SdkUuid = Schema.TemplateLiteral([
  Schema.String,
  "-",
  Schema.String,
  "-",
  Schema.String,
  "-",
  Schema.String,
  "-",
  Schema.String
]).check(Schema.isUUID())

const sdkUuidOf = Schema.decodeUnknownEffect(SdkUuid)

const quoted = (text: string) => Array.join(Array.map(text.split("\n"), (line) => `> ${line}`), "\n")

const contentBlock = (part: MessagePart.UserPart): ContentBlockParam =>
  Match.value(part).pipe(
    Match.discriminatorsExhaustive("type")({
      text: ({ text }): ContentBlockParam => ({ type: "text", text }),
      quote: ({ text }): ContentBlockParam => ({ type: "text", text: quoted(text) }),
      "file-ref": ({ fileId, name, mediaType }): ContentBlockParam => ({
        type: "text",
        text: `[Attached file ${name ?? fileId} (${mediaType}); its contents are not available to you yet.]`
      })
    })
  )

const appContextBlock = (context: NonNullable<SessionPrompt["appContext"]>[number]): ContentBlockParam => ({
  type: "text",
  text: `[The ${context.serverName} app (${context.toolCallId}) updated what it tells you: ${JSON.stringify(context.content)}]`
})

const userMessage = Effect.fnUntraced(function*(prompt: SessionPrompt) {
  const uuid = yield* Effect.orDie(sdkUuidOf(prompt.message))
  const message: SDKUserMessage = {
    type: "user",
    message: { role: "user", content: [...Array.map(prompt.parts, contentBlock), ...Array.map(prompt.appContext ?? [], appContextBlock)] },
    parent_tool_use_id: null,
    uuid
  }

  return message
})

export class ThreadSessions extends Context.Service<ThreadSessions, {
  session(request: {
    readonly threadId: ThreadId.ThreadId
    readonly start: SessionStart
    readonly newSessionOptions: LazyArg<Options>
    readonly environment: Record<string, string>
    readonly requests: {
      permission(request: PermissionRequest): Effect.Effect<PermissionDecision>
      elicitation(request: ElicitationRequest): Effect.Effect<ElicitationDecision>
    }
  }): Effect.Effect<{
    turn(prompt: SessionPrompt): Stream.Stream<unknown, ClaudeSdkError>
    readonly queuedTurn: Stream.Stream<unknown, ClaudeSdkError>
    steer(prompt: SessionPrompt): Effect.Effect<void, ClaudeSdkError>
    readonly interrupt: Effect.Effect<ReadonlyArray<typeof Ids.ClientMessageId.Type>, ClaudeSdkError>
    readonly anchor: Effect.Effect<Option.Option<Anchor>>
  }>
  close(threadId: ThreadId.ThreadId): Effect.Effect<void>
}>()("sth-pocket/assistant/session/ThreadSessions") {
  static readonly layer = Layer.effect(
    ThreadSessions,
    Effect.gen(function*() {
      const sdk = yield* ClaudeSdk
      const context = yield* Effect.context<never>()
      const sessionsScope = yield* Effect.scope
      const openSessions = yield* SynchronizedRef.make(HashMap.empty<ThreadId.ThreadId, OpenSession>())

      const openSession = Effect.fnUntraced(function*(request: SessionRequest) {
        const input = yield* Queue.unbounded<SDKUserMessage>()
        const frames = yield* Queue.unbounded<unknown, ClaudeSdkError | Cause.Done>()
        const ended = yield* Ref.make(false)
        const latestAnchor = yield* Ref.make(Option.none<Anchor>())
        const idle = yield* Semaphore.make(1)

        const running = yield* sdk.open({
          input: Stream.fromQueue(input),
          environment: request.environment,
          options: {
            ...request.newSessionOptions(),
            ...resumeOptions(request.start),
            ...SdkCallbacks.of({ threadId: request.threadId, requests: request.requests, context })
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

        const framesUntilResult = Stream.fromQueue(frames).pipe(Stream.takeUntil(endsTurn))

        const whenIdle = Effect.acquireRelease(idle.take(1), () => idle.release(1))

        const turn = (prompt: SessionPrompt) =>
          Stream.unwrap(Effect.gen(function*() {
            yield* whenIdle

            const message = yield* userMessage(prompt)

            yield* Queue.offer(input, message)

            return framesUntilResult
          }))

        const queuedTurn = Stream.unwrap(Effect.as(whenIdle, framesUntilResult))

        const steer = Effect.fnUntraced(function*(prompt: SessionPrompt) {
          const message = yield* userMessage(prompt)

          yield* running.streamInput([{ ...message, priority: "next" }])
        })

        const interrupt = Effect.gen(function*() {
          const response = yield* running.interrupt
          const receipt = yield* decodeInterruptReceipt(response).pipe(
            Effect.mapError((cause) => new ClaudeSdkError({ cause }))
          )

          return Array.getSomes(Array.map(receipt?.still_queued ?? [], (uuid) => decodeClientMessageId(uuid)))
        })

        return { session: { turn, queuedTurn, steer, interrupt, anchor: Ref.get(latestAnchor) }, ended }
      })

      const liveSession = Effect.fnUntraced(function*(found: Option.Option<OpenSession>) {
        if (Option.isNone(found)) return Option.none<OpenSession>()

        const ended = yield* Ref.get(found.value.ended)

        return ended ? Option.none<OpenSession>() : found
      })

      const closeStale = (stale: Option.Option<OpenSession>) =>
        Option.match(stale, {
          onNone: () => Effect.void,
          onSome: (open) => Scope.close(open.scope, Exit.void)
        })

      const replaceSession = Effect.fnUntraced(function*(
        sessions: HashMap.HashMap<ThreadId.ThreadId, OpenSession>,
        request: SessionRequest
      ) {
        yield* closeStale(HashMap.get(sessions, request.threadId))

        const scope = yield* Scope.fork(sessionsScope)
        const opened = yield* openSession(request).pipe(Scope.provide(scope))

        return [opened.session, HashMap.set(sessions, request.threadId, { ...opened, scope })] as const
      })

      const reuseOrOpen = Effect.fnUntraced(function*(
        sessions: HashMap.HashMap<ThreadId.ThreadId, OpenSession>,
        request: SessionRequest
      ) {
        const live = yield* liveSession(HashMap.get(sessions, request.threadId))

        return yield* Option.match(live, {
          onNone: () => replaceSession(sessions, request),
          onSome: (open) => Effect.succeed([open.session, sessions] as const)
        })
      })

      const session = Effect.fn("ThreadSessions.session")(function*(request: SessionRequest) {
        return yield* SynchronizedRef.modifyEffect(openSessions, (sessions) => reuseOrOpen(sessions, request))
      })

      const close = Effect.fn("ThreadSessions.close")(function*(threadId: ThreadId.ThreadId) {
        yield* SynchronizedRef.updateEffect(openSessions, (sessions) =>
          Effect.as(closeStale(HashMap.get(sessions, threadId)), HashMap.remove(sessions, threadId)))
      })

      return ThreadSessions.of({ session, close })
    })
  )
}
