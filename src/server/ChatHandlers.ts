import { Actor, Ids, ProtocolError, Rpcs, Settings, ThreadId, type ThreadState } from "@chat-primitives/core/protocol"
import { Effect, Option, Stream } from "effect"
import { AppParts } from "../chat/AppParts.ts"
import { ChatServerInfo } from "../chat/ChatServerInfo.ts"
import { type Caller, ThreadWriter } from "../chat/ThreadWriter.ts"
import { RouterClient } from "../mcp/RouterClient.ts"
import { ThreadEventLog } from "../thread/ThreadEventLog.ts"
import { ToolGrants } from "../tools/ToolGrants.ts"
import { ChatFiles, chunkSize, maxUploadBytes } from "./ChatFiles.ts"
import { FileAccess } from "./FileAccess.ts"
import { ThreadLists } from "./ThreadLists.ts"

const [PersonInitiator] = Actor.Initiator.members

export const owner: Caller = { device: "web", initiator: PersonInitiator.make({ userId: Ids.UserId.make("sth") }) }

const serverInfo = { ...ChatServerInfo, limits: { maxUploadBytes, chunkSize } }

const settingsDescriptor: typeof Settings.SettingsDescriptor.Type = { fields: [], presets: [] }

const anthropicProcessing = { _tag: "Provider", name: "anthropic", retention: { _tag: "Unknown" }, trainsOnData: false } as const

const unmeasuredPreflight = { inputTokens: 0, contextWindow: 200_000, processing: anthropicProcessing, manifest: [] }

const appRefused = (reason: ProtocolError.McpAppRefused["reason"]) => new ProtocolError.McpAppRefused({ reason })

export const ChatHandlers = Rpcs.ChatRpcs.toLayer(Effect.gen(function*() {
  const writer = yield* ThreadWriter
  const log = yield* ThreadEventLog
  const lists = yield* ThreadLists
  const files = yield* ChatFiles
  const access = yield* FileAccess
  const grants = yield* ToolGrants
  const router = yield* RouterClient

  const liveThread = Effect.fnUntraced(function*(threadId: ThreadId.ThreadId): Effect.fn.Return<ThreadState.ThreadState, ProtocolError.ThreadNotFound> {
    const state = yield* Effect.orDie(log.snapshot(threadId))

    if (!state.meta.created || state.meta.deleted) return yield* new ProtocolError.ThreadNotFound({ threadId })

    return state
  })

  const follow = (request: { readonly threadId: ThreadId.ThreadId; readonly after?: Ids.Sequence }) =>
    Stream.unwrap(Effect.as(liveThread(request.threadId), log.follow(request).pipe(Stream.catchTag("ThreadEventLogError", Stream.die))))

  const readResource = Effect.fnUntraced(function*(request: { readonly threadId: ThreadId.ThreadId; readonly toolCallId: Ids.ToolCallId; readonly uri: string }) {
    const state = yield* liveThread(request.threadId)

    if (Option.isNone(AppParts.find(state, request.toolCallId))) return yield* appRefused("unknown-tool-call")

    return yield* router.readResource(request.uri).pipe(Effect.mapError(() => appRefused("server-unavailable")))
  })

  const fileAccess = Effect.fnUntraced(function*(request: { readonly fileId: Ids.FileId }) {
    const stored = yield* files.read(request.fileId)

    yield* liveThread(stored.threadId).pipe(Effect.mapError(() => new ProtocolError.FileNotFound({ fileId: request.fileId })))

    return yield* access.grant(request.fileId)
  })

  const revokeGrant = Effect.fnUntraced(function*(request: { readonly grantId: typeof Ids.GrantId.Type }) {
    const removed = yield* Effect.orDie(grants.revoke(request.grantId))

    if (!removed) return yield* new ProtocolError.GrantNotFound({ grantId: request.grantId })
  })

  return {
    createThread: (command) => writer.createThread({ ...command, caller: owner }),
    threadAction: (command) => writer.threadAction({ ...command, caller: owner }),
    selectBranch: (command) => writer.selectBranch({ ...command, caller: owner }),
    fork: (command) => writer.fork({ ...command, caller: owner }),
    send: (command) => writer.send({ ...command, caller: owner }),
    regenerate: (command) => writer.regenerate({ ...command, caller: owner }),
    stop: (command) => writer.stop({ ...command, caller: owner }),
    resumeQueue: (command) => writer.resumeQueue({ ...command, caller: owner }),
    editQueue: (command) => writer.editQueue({ ...command, caller: owner }),
    respond: (command) => writer.respond(command),
    provideSecret: (command) => writer.provideSecret(command),
    mcpAppCall: (command) => writer.mcpAppCall({ ...command, caller: owner }),
    subscribe: follow,
    snapshot: ({ threadId }) => liveThread(threadId),
    preflight: ({ threadId }) => Effect.as(liveThread(threadId), unmeasuredPreflight),
    readResource,
    listAction: (command) => lists.act(command),
    markRead: (command) => lists.markRead(command),
    importArchive: () => Stream.fail(new ProtocolError.ImportRejected({ reason: "unknown-format", detail: "Importing archives is not supported yet." })),
    listThreads: ({ filter }) => lists.list(filter ?? {}),
    search: () => Stream.empty,
    beginUpload: (command) => Effect.andThen(liveThread(command.threadId), files.begin(command)),
    uploadChunk: (chunk) => files.chunk(chunk),
    completeUpload: (completion) => files.complete(completion),
    fileAccess,
    revokeGrant,
    listGrants: ({ scope }) => Stream.fromIterableEffect(Effect.orDie(grants.list(scope))),
    serverInfo: () => Effect.succeed(serverInfo),
    settingsDescriptor: () => Effect.succeed(settingsDescriptor),
    present: () => Stream.never
  }
}))
