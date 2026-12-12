import { Array, Data, DateTime, Option, Record, Schema } from "effect"
import { dual } from "effect/Function"
import * as Apps from "./Apps.ts"
import * as Conversation from "./Conversation.ts"
import * as Files from "./Files.ts"
import type { MessageId, RequestId, TurnId } from "./Ids.ts"
import { Sequence } from "./Ids.ts"
import type { PrivacyFloor } from "./Processing.ts"
import * as Requests from "./Requests.ts"
import * as Run from "./Run.ts"
import { ThreadEventBody, type ThreadEvent } from "./ThreadEvent.ts"
import { ThreadId } from "./ThreadId.ts"
import * as ThreadMeta from "./ThreadMeta.ts"

export const ThreadState = Schema.Struct({
  threadId: ThreadId,
  cursor: Schema.NullOr(Sequence),
  conversation: Conversation.ConversationState,
  run: Run.RunState,
  requests: Requests.RequestsState,
  meta: ThreadMeta.ThreadMetaState,
  files: Files.FilesState,
  apps: Apps.AppsState
})

export type ThreadState = typeof ThreadState.Type

export const ThreadSnapshot = ThreadState

export const empty = (threadId: ThreadId): ThreadState => ({
  threadId,
  cursor: null,
  conversation: Conversation.empty,
  run: Run.empty,
  requests: Requests.empty,
  meta: ThreadMeta.empty,
  files: Files.empty,
  apps: Apps.empty
})

export const isApplied: {
  (event: ThreadEvent): (state: ThreadState) => boolean
  (state: ThreadState, event: ThreadEvent): boolean
} = dual(2, (state: ThreadState, event: ThreadEvent): boolean => state.cursor !== null && event.seq <= state.cursor)

const isOfOpenTurn = (state: ThreadState, entry: Conversation.MessageEntry): boolean =>
  entry.message.turnId !== null && entry.message.turnId === state.run.openTurn?.turnId

const mayRetract =
  (state: ThreadState) =>
  (id: MessageId): boolean =>
    Option.match(Record.get(state.conversation.messages, id), {
      onNone: () => true,
      onSome: (entry) => isOfOpenTurn(state, entry)
    })

const withinOpenTurn = (
  state: ThreadState,
  retracted: typeof Conversation.MessagesRetracted.Type
): Option.Option<Conversation.ConversationEvent> =>
  Option.map(
    Array.match(retracted.messageIds.filter(mayRetract(state)), {
      onEmpty: () => Option.none(),
      onNonEmpty: Option.some
    }),
    (messageIds) => ({ ...retracted, messageIds })
  )

const scoped = (
  state: ThreadState,
  body: Conversation.ConversationEvent
): Option.Option<Conversation.ConversationEvent> =>
  Conversation.ConversationEvent.guards.MessagesRetracted(body) ? withinOpenTurn(state, body) : Option.some(body)

const settledIds = (body: Conversation.ConversationEvent): ReadonlyArray<MessageId> =>
  Conversation.ConversationEvent.match(body, {
    MessageSettled: ({ message }) => [message.id],
    MessagesRetracted: ({ messageIds }) => messageIds,
    BranchSelected: () => []
  })

const conversationStep = (state: ThreadState, event: ThreadEvent, body: Conversation.ConversationEvent): ThreadState =>
  Option.match(scoped(state, body), {
    onNone: () => state,
    onSome: (inScope) => ({
      ...state,
      conversation: Conversation.apply(state.conversation, { ...event, body: inScope }),
      run: Run.forget(state.run, settledIds(inScope))
    })
  })

const isKnownPreview = (state: ThreadState, body: Run.RunEvent): boolean =>
  Run.RunEvent.guards.PreviewStarted(body) && Conversation.knows(state.conversation, body.messageId)

const runStep = (state: ThreadState, event: ThreadEvent, body: Run.RunEvent): ThreadState =>
  isKnownPreview(state, body) ? state : { ...state, run: Run.apply(state.run, { body, at: event.at }) }

const route = (state: ThreadState, event: ThreadEvent): ThreadState => {
  const toConversation = (body: Conversation.ConversationEvent) => conversationStep(state, event, body)
  const toRun = (body: Run.RunEvent) => runStep(state, event, body)
  const toRequests = (body: Requests.RequestEvent) => ({ ...state, requests: Requests.apply(state.requests, body) })
  const toMeta = (body: ThreadMeta.ThreadMetaEvent) => ({ ...state, meta: ThreadMeta.apply(state.meta, body) })
  const toFiles = (body: Files.FileEvent) => ({ ...state, files: Files.apply(state.files, body) })
  const toApps = (body: Apps.AppEvent) => ({ ...state, apps: Apps.apply(state.apps, body) })

  return ThreadEventBody.match(event.body, {
    MessageSettled: toConversation,
    MessagesRetracted: toConversation,
    BranchSelected: toConversation,
    TurnStarted: toRun,
    PreviewStarted: toRun,
    PreviewStreamed: toRun,
    PreviewDropped: toRun,
    TurnSteered: toRun,
    QueueChanged: toRun,
    TurnEnded: toRun,
    RequestOpened: toRequests,
    RequestResolved: toRequests,
    RequestWithdrawn: toRequests,
    ThreadCreated: toMeta,
    ThreadRetitled: toMeta,
    ThreadSettingsChanged: toMeta,
    RetentionChanged: toMeta,
    SharesChanged: toMeta,
    RouteChanged: toMeta,
    ThreadDeleted: toMeta,
    FileUnavailable: toFiles,
    AppContextUpdated: toApps
  })
}

export const apply: {
  (event: ThreadEvent): (state: ThreadState) => ThreadState
  (state: ThreadState, event: ThreadEvent): ThreadState
} = dual(2, (state: ThreadState, event: ThreadEvent): ThreadState =>
  isApplied(state, event) ? state : { ...route(state, event), cursor: event.seq }
)

export const replay: {
  (events: ReadonlyArray<ThreadEvent>): (state: ThreadState) => ThreadState
  (state: ThreadState, events: ReadonlyArray<ThreadEvent>): ThreadState
} = dual(2, (state: ThreadState, events: ReadonlyArray<ThreadEvent>): ThreadState =>
  Array.reduce(events, state, (folded, event) => apply(folded, event))
)

export type RunStatus = Data.TaggedEnum<{
  Idle: { readonly queueHeld: boolean }
  Running: { readonly turnId: TurnId }
  AwaitingInput: { readonly turnId: TurnId; readonly requestIds: ReadonlyArray<RequestId> }
  Interrupted: { readonly queueHeld: boolean }
  Failed: { readonly message: string; readonly retryable: boolean }
  LimitReached: { readonly limit: Run.LimitKind; readonly resetsAt: Option.Option<DateTime.Utc> }
  RouteRefused: { readonly floor: PrivacyFloor }
}>

export const RunStatus = Data.taggedEnum<RunStatus>()

const afterTurn = (run: Run.RunState): RunStatus =>
  run.lastOutcome === null
    ? RunStatus.Idle({ queueHeld: run.queueHeld })
    : Run.TurnOutcome.match(run.lastOutcome, {
        Completed: () => RunStatus.Idle({ queueHeld: run.queueHeld }),
        Interrupted: () => RunStatus.Interrupted({ queueHeld: run.queueHeld }),
        Failed: ({ message, retryable }) => RunStatus.Failed({ message, retryable }),
        LimitReached: ({ limit, resetsAt }) =>
          RunStatus.LimitReached({ limit, resetsAt: Option.fromUndefinedOr(resetsAt) }),
        RouteRefused: ({ floor }) => RunStatus.RouteRefused({ floor })
      })

const duringTurn = (state: ThreadState, turnId: TurnId): RunStatus =>
  Array.match(Requests.openFromTurn(state.requests, turnId), {
    onEmpty: () => RunStatus.Running({ turnId }),
    onNonEmpty: (requestIds) => RunStatus.AwaitingInput({ turnId, requestIds })
  })

export const runStatus = (state: ThreadState): RunStatus =>
  state.run.openTurn === null ? afterTurn(state.run) : duringTurn(state, state.run.openTurn.turnId)

export const pendingSteers = (state: ThreadState): ReadonlyArray<MessageId> =>
  state.run.steers.filter((id) => !Conversation.knows(state.conversation, id))

export type VisibleMessage = Data.TaggedEnum<{
  Settled: { readonly entry: Conversation.MessageEntry }
  Previewing: { readonly preview: Run.Preview }
}>

export const VisibleMessage = Data.taggedEnum<VisibleMessage>()

const openTurnPreviews = (state: ThreadState): ReadonlyArray<Run.Preview> =>
  Record.values(state.run.previews).filter((preview) => preview.turnId === state.run.openTurn?.turnId)

export const visibleMessages = (state: ThreadState): ReadonlyArray<VisibleMessage> => [
  ...Conversation.path(state.conversation).map((entry) => VisibleMessage.Settled({ entry })),
  ...openTurnPreviews(state).map((preview) => VisibleMessage.Previewing({ preview }))
]
