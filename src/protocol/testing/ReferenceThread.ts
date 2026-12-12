import { Array, DateTime, Option, Record } from "effect"
import { Response } from "effect/ai"
import { flow, identity, pipe } from "effect/Function"
import type { Device, Initiator } from "../Actor.ts"
import * as Actor from "../Actor.ts"
import * as Apps from "../Apps.ts"
import * as Conversation from "../Conversation.ts"
import * as Files from "../Files.ts"
import { AgentId, type CommandId, FileId, MessageId, RequestId, Sequence, ToolCallId, TurnId, UserId } from "../Ids.ts"
import { Author, type Message } from "../Message.ts"
import type { UserPart } from "../MessagePart.ts"
import * as Requests from "../Requests.ts"
import * as Run from "../Run.ts"
import { QueueEdit } from "../Rpcs.ts"
import type { SettingsValues } from "../Settings.ts"
import { ThreadEvent, type ThreadEventBody } from "../ThreadEvent.ts"
import { PersistentThreadId, type ThreadId } from "../ThreadId.ts"
import * as ThreadMeta from "../ThreadMeta.ts"
import * as ThreadState from "../ThreadState.ts"

export type Origin = {
  readonly device: Device | null
  readonly initiator: Initiator
  readonly commandId: CommandId | null
}

export type Draft = {
  readonly state: ThreadState.ThreadState
  readonly events: ReadonlyArray<ThreadEvent>
  readonly origin: Origin
}

export type Decision = (draft: Draft) => Draft

export const person = UserId.make("person")

export const agent = AgentId.make("agent")

export const agentOrigin: Origin = {
  device: null,
  initiator: Actor.Initiator.cases.Agent.make({ agentId: agent }),
  commandId: null
}

export const personOrigin = (commandId: CommandId | null): Origin => ({
  device: "web",
  initiator: Actor.Initiator.cases.Person.make({ userId: person }),
  commandId
})

export const personActor: Actor.Actor = {
  initiator: Actor.Initiator.cases.Person.make({ userId: person }),
  device: "web",
  channel: "screen"
}

export const begin = (state: ThreadState.ThreadState, origin: Origin): Draft => ({ state, events: [], origin })

export const decide = (state: ThreadState.ThreadState, origin: Origin, decision: Decision): Draft =>
  decision(begin(state, origin))

const nextSeq = (draft: Draft): number => (draft.state.cursor ?? 0) + 1

export const instantAt = (seq: number): DateTime.Utc => DateTime.makeUnsafe(seq * 1000)

const minted = (draft: Draft, kind: string): string => `${kind}-${nextSeq(draft)}`

export const uuidAt = (seq: number): string => `00000000-0000-4000-8000-${seq.toString(16).padStart(12, "0")}`

export const push =
  (body: ThreadEventBody): Decision =>
  (draft) => {
    const event = ThreadEvent.make({
      threadId: draft.state.threadId,
      seq: Sequence.make(nextSeq(draft)),
      at: instantAt(nextSeq(draft)),
      device: draft.origin.device,
      initiator: draft.origin.initiator,
      commandId: draft.origin.commandId,
      body
    })

    return { ...draft, state: ThreadState.apply(draft.state, event), events: Array.append(draft.events, event) }
  }

const pushAll =
  (bodies: ReadonlyArray<ThreadEventBody>): Decision =>
  (draft) =>
    Array.reduce(bodies, draft, (current, body) => push(body)(current))

const when =
  (holds: (draft: Draft) => boolean, decision: Decision): Decision =>
  (draft) =>
    holds(draft) ? decision(draft) : draft

const withDraft =
  (decision: (draft: Draft) => Decision): Decision =>
  (draft) =>
    decision(draft)(draft)

export const openTurn = (state: ThreadState.ThreadState): Option.Option<typeof Run.OpenTurn.Type> =>
  Option.fromNullOr(state.run.openTurn)

export const isRunning = (draft: Draft): boolean => draft.state.run.openTurn !== null

const isIdle = (draft: Draft): boolean => !isRunning(draft)

const authorFor = (initiator: Initiator) =>
  Actor.Initiator.match(initiator, {
    Person: ({ userId }) => Author.cases.Person.make({ userId }),
    Agent: ({ agentId }) => Author.cases.Agent.make({ agentId }),
    App: ({ toolCallId, serverName }) => Author.cases.App.make({ toolCallId, serverName }),
    Schedule: () => Author.cases.System.make({}),
    Trigger: () => Author.cases.System.make({}),
    Import: () => Author.cases.System.make({}),
    System: () => Author.cases.System.make({})
  })

const agentAuthor = Author.cases.Agent.make({ agentId: agent })

export type Prompt = {
  readonly id: MessageId
  readonly parts: Array.NonEmptyReadonlyArray<UserPart>
  readonly parentId: MessageId | null
  readonly initiator: Initiator
}

const settled = (draft: Draft, message: Omit<Message, "createdAt" | "aborted">): ThreadEventBody =>
  Conversation.MessageSettled.make({ message: { ...message, createdAt: instantAt(nextSeq(draft)), aborted: false } })

const settlePrompt = (prompt: Prompt, turnId: TurnId): Decision =>
  withDraft((draft) =>
    push(
      settled(draft, {
        id: prompt.id,
        parentId: prompt.parentId,
        turnId,
        author: authorFor(prompt.initiator),
        parts: prompt.parts
      })
    )
  )

const startTurn = (turnId: TurnId, answers: Array.NonEmptyReadonlyArray<MessageId>): Decision =>
  flow(
    when(
      (draft) => draft.state.conversation.activeLeaf !== Array.lastNonEmpty(answers),
      push(Conversation.BranchSelected.make({ leafId: Array.lastNonEmpty(answers), cause: "turn" }))
    ),
    push(Run.TurnStarted.make({ turnId, answers }))
  )

const turnIdFor = (draft: Draft): TurnId => TurnId.make(minted(draft, "turn"))

export const beginTurnWith = (prompt: Prompt): Decision =>
  withDraft((draft) => {
    const turnId = turnIdFor(draft)

    return flow(settlePrompt(prompt, turnId), startTurn(turnId, [prompt.id]))
  })

const queueChanged = (items: ReadonlyArray<Run.QueueItem>, held: boolean): Decision =>
  push(Run.QueueChanged.make({ items, held }))

export const startNextQueued: Decision = (draft) => {
  if (isRunning(draft)) return draft

  return Array.match(draft.state.run.queue, {
    onEmpty: () => draft,
    onNonEmpty: ([item, ...rest]) =>
      pipe(
        draft,
        queueChanged(rest, false),
        beginTurnWith({
          id: item.id,
          parts: item.parts,
          parentId: draft.state.conversation.activeLeaf,
          initiator: item.initiator
        })
      )
  })
}

export type Send = {
  readonly id: MessageId
  readonly parts: Array.NonEmptyReadonlyArray<UserPart>
  readonly parentId: Option.Option<MessageId>
  readonly mode: "queue" | "steer"
  readonly settings: SettingsValues
}

const promptOf = (draft: Draft, send: Send): Prompt => ({
  id: send.id,
  parts: send.parts,
  parentId: Option.getOrElse(send.parentId, () => draft.state.conversation.activeLeaf),
  initiator: draft.origin.initiator
})

const queueItemOf = (draft: Draft, send: Send): Run.QueueItem => ({
  id: send.id,
  parts: send.parts,
  settings: send.settings,
  enqueuedAt: instantAt(nextSeq(draft)),
  device: draft.origin.device,
  initiator: draft.origin.initiator
})

const steerInto = (turnId: TurnId, send: Send): Decision =>
  flow(push(Run.TurnSteered.make({ turnId, messageId: send.id })), (draft) =>
    settlePrompt({ ...promptOf(draft, send), parentId: draft.state.conversation.activeLeaf }, turnId)(draft)
  )

const steer = (send: Send): Decision =>
  withDraft((draft) =>
    Option.match(openTurn(draft.state), {
      onNone: () => beginTurnWith(promptOf(draft, send)),
      onSome: ({ turnId }) => steerInto(turnId, send)
    })
  )

const enqueue = (send: Send): Decision =>
  withDraft((draft) => {
    const queue = Array.append(draft.state.run.queue, queueItemOf(draft, send))
    if (isRunning(draft)) return queueChanged(queue, draft.state.run.queueHeld)
    if (draft.state.run.queueHeld) return flow(queueChanged(queue, false), startNextQueued)

    return beginTurnWith(promptOf(draft, send))
  })

export const send = (input: Send): Decision => (input.mode === "steer" ? steer(input) : enqueue(input))

const movedTo = (
  queue: ReadonlyArray<Run.QueueItem>,
  move: { readonly id: MessageId; readonly toIndex: number }
): ReadonlyArray<Run.QueueItem> => {
  const others = queue.filter((item) => item.id !== move.id)

  return Option.match(
    Array.findFirst(queue, (item) => item.id === move.id),
    {
      onNone: () => queue,
      onSome: (item) => [...others.slice(0, move.toIndex), item, ...others.slice(move.toIndex)]
    }
  )
}

const edited = (queue: ReadonlyArray<Run.QueueItem>, edit: QueueEdit): ReadonlyArray<Run.QueueItem> =>
  QueueEdit.match(edit, {
    Remove: ({ id }) => queue.filter((item) => item.id !== id),
    Replace: ({ id, parts }) => queue.map((item) => (item.id === id ? { ...item, parts } : item)),
    Move: (move) => movedTo(queue, move),
    SendNow: ({ id }) => movedTo(queue, { id, toIndex: 0 })
  })

export const editQueue = (edit: QueueEdit): Decision =>
  withDraft((draft) =>
    flow(
      queueChanged(edited(draft.state.run.queue, edit), draft.state.run.queueHeld),
      when(() => QueueEdit.guards.SendNow(edit), startNextQueued)
    )
  )

const openPreviews = (state: ThreadState.ThreadState): ReadonlyArray<Run.Preview> =>
  Record.values(state.run.previews).filter((preview) => preview.turnId === state.run.openTurn?.turnId)

const withdrawOpenRequests = (reason: Requests.WithdrawReason): Decision =>
  withDraft((draft) =>
    Option.match(openTurn(draft.state), {
      onNone: () => identity,
      onSome: ({ turnId }) =>
        pushAll(
          Requests.openFromTurn(draft.state.requests, turnId).map((requestId) =>
            Requests.RequestWithdrawn.make({ requestId, reason })
          )
        )
    })
  )

const dropOpenPreviews: Decision = withDraft((draft) =>
  Array.match(
    openPreviews(draft.state).map((preview) => preview.messageId),
    {
      onEmpty: () => identity,
      onNonEmpty: (messageIds) => push(Run.PreviewDropped.make({ messageIds, reason: "discarded" }))
    }
  )
)

const ended = (outcome: Run.TurnOutcome): Decision =>
  withDraft((draft) =>
    Option.match(openTurn(draft.state), {
      onNone: () => identity,
      onSome: ({ turnId }) =>
        push(
          Run.TurnEnded.make({
            turnId,
            outcome,
            usage: { inputTokens: 10, outputTokens: 5, cacheReadTokens: 0, cacheWriteTokens: 0 }
          })
        )
    })
  )

const afterStop = (queue: "hold" | "clear" | "continue"): Decision =>
  withDraft((draft) => {
    if (queue === "hold") return queueChanged(draft.state.run.queue, true)
    if (queue === "clear") return queueChanged([], false)

    return flow(queueChanged(draft.state.run.queue, false), startNextQueued)
  })

export const stop = (queue: "hold" | "clear" | "continue"): Decision =>
  when(
    isRunning,
    flow(
      dropOpenPreviews,
      withdrawOpenRequests("interrupted"),
      ended(Run.TurnOutcome.cases.Interrupted.make({ by: "person" })),
      afterStop(queue)
    )
  )

export const resumeQueue: Decision = when(
  (draft) => draft.state.run.queueHeld,
  flow((draft: Draft) => queueChanged(draft.state.run.queue, false)(draft), startNextQueued)
)

const previewText = (preview: Run.Preview): string =>
  preview.parts.map((part) => (part.type === "text-delta" ? part.delta : "")).join("")

const reply = (input: { readonly id: MessageId; readonly text: string }): Decision =>
  withDraft((draft) =>
    Option.match(openTurn(draft.state), {
      onNone: () => identity,
      onSome: ({ turnId }) =>
        push(
          settled(draft, {
            id: input.id,
            parentId: draft.state.conversation.activeLeaf,
            turnId,
            author: agentAuthor,
            parts: [{ type: "text", text: input.text }]
          })
        )
    })
  )

const freshReplyId = (draft: Draft): MessageId => MessageId.make(minted(draft, "reply"))

export const settleReply: Decision = when(
  isRunning,
  withDraft((draft) =>
    Option.match(Array.head(openPreviews(draft.state)), {
      onNone: () => reply({ id: freshReplyId(draft), text: "done" }),
      onSome: (preview) => reply({ id: preview.messageId, text: previewText(preview) })
    })
  )
)

const hasAgentReply = (state: ThreadState.ThreadState): boolean =>
  Record.values(state.conversation.messages).some(
    (entry) => entry.message.turnId === state.run.openTurn?.turnId && Author.guards.Agent(entry.message.author)
  )

const settleOpenPreviews: Decision = withDraft((draft) =>
  Array.match(openPreviews(draft.state), {
    onEmpty: () => when((current) => !hasAgentReply(current.state), settleReply),
    onNonEmpty: () => flow(settleReply, settleOpenPreviews)
  })
)

export const finishTurn = (outcome: Run.TurnOutcome): Decision =>
  when(
    isRunning,
    flow(
      settleOpenPreviews,
      withdrawOpenRequests("turn-ended"),
      ended(outcome),
      when((draft) => !draft.state.run.queueHeld, startNextQueued)
    )
  )

const textDelta = (text: string): Run.PreviewPart => Response.makePart("text-delta", { id: "text", delta: text })

const startPreview = (turnId: TurnId): Decision =>
  withDraft((draft) =>
    push(
      Run.PreviewStarted.make({
        messageId: freshReplyId(draft),
        turnId,
        parentId: draft.state.conversation.activeLeaf,
        author: agentAuthor
      })
    )
  )

const streamInto = (preview: Run.Preview, text: string): Decision =>
  push(Run.PreviewStreamed.make({ messageId: preview.messageId, part: textDelta(text) }))

export const streamPreview = (text: string): Decision =>
  withDraft((draft) =>
    Option.match(openTurn(draft.state), {
      onNone: () => identity,
      onSome: ({ turnId }) =>
        Option.match(Array.head(openPreviews(draft.state)), {
          onNone: () => flow(startPreview(turnId), streamPreview(text)),
          onSome: (preview) => streamInto(preview, text)
        })
    })
  )

export const dropPreview: Decision = withDraft((draft) =>
  Option.match(Array.head(openPreviews(draft.state)), {
    onNone: () => identity,
    onSome: (preview) => push(Run.PreviewDropped.make({ messageIds: [preview.messageId], reason: "superseded" }))
  })
)

const hasChildren = (state: ThreadState.ThreadState, id: MessageId): boolean =>
  Record.values(state.conversation.messages).some((entry) => entry.message.parentId === id)

const isSupersedable =
  (state: ThreadState.ThreadState) =>
  (entry: Conversation.MessageEntry): boolean => {
    if (entry.message.turnId !== state.run.openTurn?.turnId) return false
    if (!Author.guards.Agent(entry.message.author)) return false

    return !hasChildren(state, entry.message.id)
  }

const supersedable = (state: ThreadState.ThreadState): Option.Option<Conversation.MessageEntry> =>
  Array.findFirst(Record.values(state.conversation.messages), isSupersedable(state))

const replace = (entry: Conversation.MessageEntry): Decision =>
  withDraft((draft) =>
    flow(
      push(Conversation.MessagesRetracted.make({ messageIds: [entry.message.id], reason: "superseded" })),
      push(settled(draft, { ...entry.message, id: freshReplyId(draft), parts: [{ type: "text", text: "revised" }] }))
    )
  )

export const supersede: Decision = when(
  isRunning,
  withDraft((draft) => Option.match(supersedable(draft.state), { onNone: () => identity, onSome: replace }))
)

const isOfOpenTurn =
  (state: ThreadState.ThreadState) =>
  (id: MessageId): boolean =>
    Option.isSome(
      Option.flatMap(openTurn(state), ({ turnId }) =>
        Option.filter(Record.get(state.conversation.messages, id), (entry) => entry.message.turnId === turnId)
      )
    )

export const retractWithinTurn = (messageIds: ReadonlyArray<MessageId>): Decision =>
  withDraft((draft) =>
    Array.match(messageIds.filter(isOfOpenTurn(draft.state)), {
      onEmpty: () => identity,
      onNonEmpty: (retractable) =>
        push(Conversation.MessagesRetracted.make({ messageIds: retractable, reason: "superseded" }))
    })
  )

export const rename = (title: string): Decision => push(ThreadMeta.ThreadRetitled.make({ title, by: "person" }))

export type RequestKind = "Permission" | "Question" | "Plan"

export const childThread = PersistentThreadId.make("child-thread")

export const permissionBody = Requests.RequestBody.cases.Permission.make({
  toolCallId: ToolCallId.make("tool-call"),
  tool: { name: "GetMonth", server: "budget", via: { server: "router", name: "call_tool" }, presentation: "generic" },
  toolDefinitionHash: "hash-1",
  title: "Read the budget",
  input: { month: "2026-12" },
  rememberChoices: [],
  defaultToDeny: false,
  editableInput: false
})

const requestBodies: Readonly<Record<RequestKind, Requests.RequestBody>> = {
  Permission: permissionBody,
  Question: Requests.RequestBody.cases.Question.make({
    questions: [{ id: "q", prompt: "Which one?", options: [], multiSelect: false, allowFreeText: true }]
  }),
  Plan: Requests.RequestBody.cases.Plan.make({ plan: "Do the thing", editable: false })
}

export const openRequest = (body: Requests.RequestBody): Decision =>
  withDraft((draft) =>
    Option.match(openTurn(draft.state), {
      onNone: () => identity,
      onSome: ({ turnId }) =>
        push(
          Requests.RequestOpened.make({
            request: {
              id: RequestId.make(minted(draft, "request")),
              origin: Requests.RequestOrigin.cases.Turn.make({ turnId }),
              anchor: { messageId: null, toolCallId: null },
              openedAt: instantAt(nextSeq(draft)),
              channels: ["screen"],
              mayNotRespond: [],
              body
            }
          })
        )
    })
  )

export const openRequestOfKind = (kind: RequestKind): Decision => openRequest(requestBodies[kind])

const openRequests = (state: ThreadState.ThreadState): ReadonlyArray<Requests.RequestEntry> =>
  Record.values(state.requests.entries).filter(Requests.isOpen)

const picked = <A>(items: ReadonlyArray<A>, pick: number): Option.Option<A> =>
  items.length === 0 ? Option.none() : Array.get(items, pick % items.length)

export const responseFor = (body: Requests.RequestBody): Requests.RequestResponse =>
  Requests.RequestBody.match(body, {
    Permission: () => Requests.RequestResponse.cases.Allow.make({ remember: null }),
    Question: () => Requests.RequestResponse.cases.Answer.make({ answers: {} }),
    Plan: () => Requests.RequestResponse.cases.PlanAccepted.make({}),
    Form: () => Requests.RequestResponse.cases.Declined.make({}),
    SignIn: () => Requests.RequestResponse.cases.Declined.make({}),
    Secret: () => Requests.RequestResponse.cases.Declined.make({}),
    RouteChange: () => Requests.RequestResponse.cases.Deny.make({ interrupt: false })
  })

export const resolve = (requestId: RequestId, resolution: Requests.Resolution): Decision =>
  push(Requests.RequestResolved.make({ requestId, resolution }))

export const respondTo = (pick: number): Decision =>
  withDraft((draft) =>
    Option.match(picked(openRequests(draft.state), pick), {
      onNone: () => identity,
      onSome: ({ request }) =>
        resolve(
          request.id,
          Requests.Resolution.cases.Responded.make({ response: responseFor(request.body), by: personActor })
        )
    })
  )

export const withdraw = (pick: number): Decision =>
  withDraft((draft) =>
    Option.match(picked(openRequests(draft.state), pick), {
      onNone: () => identity,
      onSome: ({ request }) => push(Requests.RequestWithdrawn.make({ requestId: request.id, reason: "timeout" }))
    })
  )

const pathOf = (state: ThreadState.ThreadState) => Conversation.path(state.conversation)

export const regenerate = (messageId: MessageId): Decision =>
  withDraft((draft) =>
    Option.match(
      Option.flatMap(Record.get(draft.state.conversation.messages, messageId), (entry) =>
        Option.fromNullOr(entry.message.parentId)
      ),
      { onNone: () => identity, onSome: (promptId) => startTurn(turnIdFor(draft), [promptId]) }
    )
  )

export const regeneratePicked = (pick: number): Decision =>
  when(
    isIdle,
    withDraft((draft) =>
      Option.match(
        picked(
          pathOf(draft.state).filter((entry) => Author.guards.Agent(entry.message.author)),
          pick
        ),
        { onNone: () => identity, onSome: (entry) => regenerate(entry.message.id) }
      )
    )
  )

export const selectBranch = (leafId: MessageId): Decision =>
  push(Conversation.BranchSelected.make({ leafId, cause: "person" }))

export const selectPicked = (pick: number): Decision =>
  when(
    isIdle,
    withDraft((draft) =>
      Option.match(
        picked(
          Record.values(draft.state.conversation.messages).filter((entry) =>
            Conversation.isVisible(draft.state.conversation, entry.message.id)
          ),
          pick
        ),
        { onNone: () => identity, onSome: (entry) => selectBranch(entry.message.id) }
      )
    )
  )

const isPersonMessage = (entry: Conversation.MessageEntry): boolean => Author.guards.Person(entry.message.author)

export const editPicked = (input: { readonly pick: number; readonly text: string }): Decision =>
  when(
    (draft) => isIdle(draft) && !draft.state.run.queueHeld,
    withDraft((draft) =>
      Option.match(picked(pathOf(draft.state).filter(isPersonMessage), input.pick), {
        onNone: () => identity,
        onSome: (entry) =>
          beginTurnWith({
            id: MessageId.make(uuidAt(nextSeq(draft))),
            parts: [{ type: "text", text: input.text }],
            parentId: entry.message.parentId,
            initiator: draft.origin.initiator
          })
      })
    )
  )

export const created = (threadSettings: ThreadMeta.ThreadSettings): Decision =>
  push(ThreadMeta.ThreadCreated.make({ forkedFrom: null, compareGroup: null, settings: threadSettings }))

export const retitle = (title: string): Decision => push(ThreadMeta.ThreadRetitled.make({ title, by: "auto" }))

export const updateAppContext = (text: string): Decision =>
  push(Apps.AppContextUpdated.make({ toolCallId: ToolCallId.make("app-call"), content: [text] }))

export const loseFile: Decision = push(
  Files.FileUnavailable.make({ fileId: FileId.make("file-1"), reason: "retention" })
)

export const defaultSettings: ThreadMeta.ThreadSettings = {
  values: {},
  privacyFloor: "any",
  redaction: "backend"
}

export const newThread = (threadId: ThreadId): Draft =>
  decide(ThreadState.empty(threadId), agentOrigin, created(defaultSettings))
