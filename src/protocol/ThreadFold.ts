import { Array, Match, Option, Record, Reducer, Schema } from "effect"
import { Response } from "effect/ai"
import { dual } from "effect/Function"
import type {
  AppEvent,
  AppsState,
  ConversationEvent,
  ConversationState,
  Cost,
  FileEvent,
  FilesState,
  MessageEntry,
  MessageId,
  Preview,
  PreviewPart,
  RequestEvent,
  RequestsState,
  RunEvent,
  RunState,
  ThreadEvent,
  ThreadId,
  ThreadMetaEvent,
  ThreadMetaState,
  ThreadState,
  Usage
} from "./ChatProtocol.ts"
import { RequestStatus, Retention } from "./ChatProtocol.ts"

const emptyUsage: Usage = { inputTokens: 0, outputTokens: 0, cacheReadTokens: 0, cacheWriteTokens: 0 }

const combineUsage = (self: Usage, that: Usage): Usage => ({
  inputTokens: self.inputTokens + that.inputTokens,
  outputTokens: self.outputTokens + that.outputTokens,
  cacheReadTokens: self.cacheReadTokens + that.cacheReadTokens,
  cacheWriteTokens: self.cacheWriteTokens + that.cacheWriteTokens
})

export const UsageTotals = {
  empty: emptyUsage,
  combine: combineUsage,
  reducer: Reducer.make(combineUsage, emptyUsage)
}

const addCost = (costs: ReadonlyArray<Cost>, cost: Cost): ReadonlyArray<Cost> =>
  Option.match(Array.findFirstIndex(costs, (held) => held.currency === cost.currency), {
    onNone: () => Array.append(costs, cost),
    onSome: (index) =>
      Array.modify(costs, index, (held) => ({
        currency: held.currency,
        amount: held.amount + cost.amount,
        estimated: held.estimated || cost.estimated
      })).pipe(Option.getOrElse(() => costs))
  })

const parentOf = (state: ConversationState, id: MessageId): MessageId | null =>
  Option.getOrElse(
    Option.orElse(
      Option.map(Record.get(state.messages, id), (entry) => entry.message.parentId),
      () => Option.map(Record.get(state.retracted, id), (tombstone) => tombstone.parentId)
    ),
    () => null
  )

const visibleWithin = (state: ConversationState, id: MessageId, steps: number): boolean => {
  if (steps < 0) return false

  const entry = Record.get(state.messages, id)

  if (Option.isNone(entry)) return false

  const parent = entry.value.message.parentId

  return parent === null || visibleWithin(state, parent, steps - 1)
}

const isVisible = (state: ConversationState, id: MessageId) =>
  visibleWithin(state, id, Record.size(state.messages))

const nearestVisibleWithin = (state: ConversationState, id: MessageId | null, steps: number): MessageId | null => {
  if (id === null || steps < 0) return null

  if (isVisible(state, id)) return id

  return nearestVisibleWithin(state, parentOf(state, id), steps - 1)
}

const nearestVisible = (state: ConversationState, id: MessageId | null) =>
  nearestVisibleWithin(state, id, Record.size(state.messages) + Record.size(state.retracted))

const knows = (state: ConversationState, id: MessageId) => Record.has(state.messages, id) || Record.has(state.retracted, id)

const pathWithin = (state: ConversationState, leaf: MessageId | null, steps: number): ReadonlyArray<MessageEntry> => {
  if (leaf === null || steps < 0) return []

  return Option.match(Record.get(state.messages, leaf), {
    onNone: () => [],
    onSome: (entry) => Array.append(pathWithin(state, entry.message.parentId, steps - 1), entry)
  })
}

const settle = (state: ConversationState, entry: MessageEntry): ConversationState => {
  if (Record.has(state.retracted, entry.message.id)) return state

  const settled = { ...state, messages: Record.set(state.messages, entry.message.id, entry) }
  const leaf = entry.message.parentId === state.activeLeaf ? entry.message.id : state.activeLeaf

  return { ...settled, activeLeaf: nearestVisible(settled, leaf) }
}

const retractOne = (state: ConversationState, id: MessageId): ConversationState =>
  Option.match(Record.get(state.messages, id), {
    onNone: () => state,
    onSome: (entry) => ({
      ...state,
      messages: Record.remove(state.messages, id),
      retracted: Record.set(state.retracted, id, { parentId: entry.message.parentId })
    })
  })

const retract = (state: ConversationState, ids: ReadonlyArray<MessageId>): ConversationState => {
  const retracted = Array.reduce(ids, state, retractOne)

  return { ...retracted, activeLeaf: nearestVisible(retracted, retracted.activeLeaf) }
}

const conversationApply = (state: ConversationState, event: ThreadEvent, body: ConversationEvent): ConversationState =>
  Match.valueTags(body, {
    MessageSettled: ({ message }) =>
      settle(state, { message, device: event.device, initiator: event.initiator, settledAt: event.seq }),
    MessagesRetracted: ({ messageIds }) => retract(state, messageIds),
    BranchSelected: ({ leafId }) => (isVisible(state, leafId) ? { ...state, activeLeaf: leafId } : state)
  })

export const Conversation = {
  empty: (): ConversationState => ({ messages: {}, retracted: {}, activeLeaf: null }),
  apply: conversationApply,
  isVisible,
  knows,
  nearestVisible,
  path: (state: ConversationState) => pathWithin(state, state.activeLeaf, Record.size(state.messages))
}

const isTextDelta = Schema.is(Response.TextDeltaPart)

const isReasoningDelta = Schema.is(Response.ReasoningDeltaPart)

const isToolParamsDelta = Schema.is(Response.ToolParamsDeltaPart)

const joinsDelta = (part: PreviewPart) => (held: PreviewPart) => {
  if (isTextDelta(part)) return isTextDelta(held) && held.id === part.id
  if (isReasoningDelta(part)) return isReasoningDelta(held) && held.id === part.id
  if (isToolParamsDelta(part)) return isToolParamsDelta(held) && held.id === part.id

  return false
}

const withMoreDelta = (part: PreviewPart) => (held: PreviewPart): PreviewPart => {
  if (isTextDelta(part) && isTextDelta(held)) return { ...held, delta: held.delta + part.delta }
  if (isReasoningDelta(part) && isReasoningDelta(held)) return { ...held, delta: held.delta + part.delta }
  if (isToolParamsDelta(part) && isToolParamsDelta(held)) return { ...held, delta: held.delta + part.delta }

  return held
}

const streamInto = (parts: ReadonlyArray<PreviewPart>, part: PreviewPart): ReadonlyArray<PreviewPart> =>
  Option.match(Array.findLastIndex(parts, joinsDelta(part)), {
    onNone: () => Array.append(parts, part),
    onSome: (index) => Array.modify(parts, index, withMoreDelta(part)).pipe(Option.getOrElse(() => parts))
  })

const forget = (state: RunState, ids: ReadonlyArray<MessageId>): RunState => ({
  ...state,
  previews: Array.reduce(ids, state.previews, (previews, id) => Record.remove(previews, id))
})

const previewsOutside = (previews: Record<MessageId, Preview>, turnId: Preview["turnId"]) =>
  Record.filter(previews, (preview) => preview.turnId !== turnId)

const endTurn = (state: RunState, body: Extract<RunEvent, { readonly _tag: "TurnEnded" }>): RunState => {
  if (state.openTurn?.turnId !== body.turnId) return state

  return {
    ...state,
    openTurn: null,
    lastOutcome: body.outcome,
    previews: previewsOutside(state.previews, body.turnId),
    usage: body.usage === undefined ? state.usage : combineUsage(state.usage, body.usage),
    cost: body.cost === undefined ? state.cost : addCost(state.cost, body.cost)
  }
}

const runApply = (state: RunState, event: ThreadEvent, body: RunEvent): RunState =>
  Match.valueTags(body, {
    TurnStarted: ({ turnId, answers }) => ({
      ...state,
      openTurn: { turnId, answers, startedAt: event.at },
      steers: Array.difference(state.steers, answers)
    }),
    PreviewStarted: ({ messageId, turnId, parentId, author }) =>
      Record.has(state.previews, messageId)
        ? state
        : { ...state, previews: Record.set(state.previews, messageId, { messageId, turnId, parentId, author, parts: [] }) },
    PreviewStreamed: ({ messageId, part }) =>
      Option.match(Record.get(state.previews, messageId), {
        onNone: () => state,
        onSome: (preview) => ({
          ...state,
          previews: Record.set(state.previews, messageId, { ...preview, parts: streamInto(preview.parts, part) })
        })
      }),
    PreviewDropped: ({ messageIds }) => forget(state, messageIds),
    TurnSteered: ({ messageId }) =>
      Array.contains(state.steers, messageId) ? state : { ...state, steers: Array.append(state.steers, messageId) },
    QueueChanged: ({ items, held }) => ({ ...state, queue: items, queueHeld: held }),
    TurnEnded: (ended) => endTurn(state, ended)
  })

export const Run = {
  empty: (): RunState => ({
    openTurn: null,
    lastOutcome: null,
    previews: {},
    queue: [],
    queueHeld: false,
    steers: [],
    usage: emptyUsage,
    cost: []
  }),
  apply: runApply,
  forget
}

const [OpenStatus, ResolvedStatus, WithdrawnStatus] = RequestStatus.members

const [IndefiniteRetention] = Retention.members

const isOpen = (status: RequestStatus) => Match.valueTags(status, { Open: () => true, Resolved: () => false, Withdrawn: () => false })

const closeRequest = (state: RequestsState, requestId: keyof RequestsState["entries"], status: RequestStatus): RequestsState =>
  Option.match(Record.get(state.entries, requestId), {
    onNone: () => state,
    onSome: (entry) =>
      isOpen(entry.status) ? { entries: Record.set(state.entries, requestId, { ...entry, status }) } : state
  })

const requestsApply = (state: RequestsState, body: RequestEvent): RequestsState =>
  Match.valueTags(body, {
    RequestOpened: ({ request }) =>
      Record.has(state.entries, request.id)
        ? state
        : { entries: Record.set(state.entries, request.id, { request, status: OpenStatus.make({}) }) },
    RequestResolved: ({ requestId, resolution }) => closeRequest(state, requestId, ResolvedStatus.make({ resolution })),
    RequestWithdrawn: ({ requestId, reason }) => closeRequest(state, requestId, WithdrawnStatus.make({ reason }))
  })

export const Requests = {
  empty: (): RequestsState => ({ entries: {} }),
  apply: requestsApply,
  isOpen
}

const metaApply = (state: ThreadMetaState, body: ThreadMetaEvent): ThreadMetaState =>
  Match.valueTags(body, {
    ThreadCreated: ({ forkedFrom, compareGroup, settings }) => ({
      ...state,
      created: true,
      forkedFrom: forkedFrom === null ? null : { threadId: forkedFrom.threadId, atMessageId: forkedFrom.atMessageId },
      compareGroup,
      settings
    }),
    ThreadRetitled: ({ title }) => ({ ...state, title }),
    ThreadSettingsChanged: ({ settings }) => ({ ...state, settings }),
    RetentionChanged: ({ retention }) => ({ ...state, retention }),
    SharesChanged: ({ shares }) => ({ ...state, shares }),
    RouteChanged: ({ processing }) => ({ ...state, processing }),
    ThreadDeleted: () => ({ ...state, deleted: true })
  })

export const ThreadMeta = {
  empty: (): ThreadMetaState => ({
    created: false,
    title: null,
    forkedFrom: null,
    compareGroup: null,
    settings: null,
    retention: IndefiniteRetention.make({}),
    shares: [],
    processing: null,
    deleted: false
  }),
  apply: metaApply
}

export const Files = {
  empty: (): FilesState => ({ unavailable: {} }),
  apply: (state: FilesState, body: FileEvent): FilesState =>
    Match.valueTags(body, {
      FileUnavailable: ({ fileId, reason }) => ({ unavailable: Record.set(state.unavailable, fileId, reason) })
    })
}

export const Apps = {
  empty: (): AppsState => ({ modelContext: {} }),
  apply: (state: AppsState, body: AppEvent): AppsState =>
    Match.valueTags(body, {
      AppContextUpdated: ({ toolCallId, content }) => ({ modelContext: Record.set(state.modelContext, toolCallId, content) })
    })
}

const conversationStep = (state: ThreadState, event: ThreadEvent, body: ConversationEvent): ThreadState => {
  const conversation = Conversation.apply(state.conversation, event, body)

  const settledIds = Match.valueTags(body, {
    MessageSettled: ({ message }) => [message.id],
    MessagesRetracted: ({ messageIds }) => messageIds,
    BranchSelected: () => []
  })

  return { ...state, conversation, run: Run.forget(state.run, settledIds) }
}

const runStep = (state: ThreadState, event: ThreadEvent, body: RunEvent): ThreadState => {
  const alreadySettled = Match.valueTags(body, {
    PreviewStarted: ({ messageId }) => Conversation.knows(state.conversation, messageId),
    TurnStarted: () => false,
    PreviewStreamed: () => false,
    PreviewDropped: () => false,
    TurnSteered: () => false,
    QueueChanged: () => false,
    TurnEnded: () => false
  })

  return alreadySettled ? state : { ...state, run: Run.apply(state.run, event, body) }
}

const route = (state: ThreadState, event: ThreadEvent): ThreadState => {
  const conversation = (body: ConversationEvent) => conversationStep(state, event, body)
  const run = (body: RunEvent) => runStep(state, event, body)
  const requests = (body: RequestEvent) => ({ ...state, requests: Requests.apply(state.requests, body) })
  const meta = (body: ThreadMetaEvent) => ({ ...state, meta: ThreadMeta.apply(state.meta, body) })

  return Match.valueTags(event.body, {
    MessageSettled: conversation,
    MessagesRetracted: conversation,
    BranchSelected: conversation,
    TurnStarted: run,
    PreviewStarted: run,
    PreviewStreamed: run,
    PreviewDropped: run,
    TurnSteered: run,
    QueueChanged: run,
    TurnEnded: run,
    RequestOpened: requests,
    RequestResolved: requests,
    RequestWithdrawn: requests,
    ThreadCreated: meta,
    ThreadRetitled: meta,
    ThreadSettingsChanged: meta,
    RetentionChanged: meta,
    SharesChanged: meta,
    RouteChanged: meta,
    ThreadDeleted: meta,
    FileUnavailable: (body) => ({ ...state, files: Files.apply(state.files, body) }),
    AppContextUpdated: (body) => ({ ...state, apps: Apps.apply(state.apps, body) })
  })
}

const isApplied = (state: ThreadState, event: ThreadEvent) => state.cursor !== null && event.seq <= state.cursor

const apply: {
  (event: ThreadEvent): (state: ThreadState) => ThreadState
  (state: ThreadState, event: ThreadEvent): ThreadState
} = dual(
  2,
  (state: ThreadState, event: ThreadEvent): ThreadState =>
    isApplied(state, event) ? state : { ...route(state, event), cursor: event.seq }
)

const knownIds = (state: ThreadState) => (id: MessageId) => Conversation.knows(state.conversation, id)

export const ThreadFold = {
  empty: (threadId: ThreadId): ThreadState => ({
    threadId,
    cursor: null,
    conversation: Conversation.empty(),
    run: Run.empty(),
    requests: Requests.empty(),
    meta: ThreadMeta.empty(),
    files: Files.empty(),
    apps: Apps.empty()
  }),
  apply,
  replay: (state: ThreadState, events: Iterable<ThreadEvent>): ThreadState => Array.reduce(Array.fromIterable(events), state, apply),
  pendingSteers: (state: ThreadState): ReadonlyArray<MessageId> => Array.filter(state.run.steers, (id) => !knownIds(state)(id))
}
