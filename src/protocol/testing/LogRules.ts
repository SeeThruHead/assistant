import { Array, Option, Record } from "effect"
import * as Conversation from "../Conversation.ts"
import type { MessageId, RequestId } from "../Ids.ts"
import type { ToolIdentity } from "../MessagePart.ts"
import * as Requests from "../Requests.ts"
import { type ThreadEvent, ThreadEventBody } from "../ThreadEvent.ts"
import * as ThreadState from "../ThreadState.ts"

export type Rule = "S2" | "S5" | "S6" | "S9" | "S14" | "S17"

export type Violation = { readonly rule: Rule; readonly seq: number; readonly detail: string }

type Scan = {
  readonly state: ThreadState.ThreadState
  readonly lastSeq: number
  readonly steered: ReadonlySet<MessageId>
  readonly queued: ReadonlySet<MessageId>
  readonly violations: ReadonlyArray<Violation>
}

type Check = (scan: Scan, event: ThreadEvent, after: ThreadState.ThreadState) => ReadonlyArray<Violation>

const violation = (rule: Rule, event: ThreadEvent, detail: string): ReadonlyArray<Violation> => [
  { rule, seq: event.seq, detail }
]

const unless = (holds: boolean, rule: Rule, event: ThreadEvent, detail: string): ReadonlyArray<Violation> =>
  holds ? [] : violation(rule, event, detail)

const increasingSeq: Check = (scan, event) =>
  unless(event.seq > scan.lastSeq, "S2", event, `seq ${event.seq} does not follow ${scan.lastSeq}`)

const turnStart: Check = (scan, event) =>
  ThreadEventBody.matchOrElse(
    event.body,
    {
      TurnStarted: ({ answers }) => [
        ...unless(scan.state.run.openTurn === null, "S5", event, "a turn started while another was open"),
        ...unless(
          scan.state.conversation.activeLeaf === Array.lastNonEmpty(answers),
          "S5",
          event,
          "the active leaf is not the last answered message when the turn starts"
        ),
        ...unless(
          answers.every((id) => Record.has(scan.state.conversation.messages, id)),
          "S5",
          event,
          "a turn answers a message that has not settled"
        ),
        ...unless(
          !scan.state.run.queueHeld || !answers.some((id) => scan.queued.has(id)),
          "S6",
          event,
          "a queued item started while the queue was held"
        )
      ]
    },
    () => []
  )

const turnEnd: Check = (scan, event, after) =>
  ThreadEventBody.matchOrElse(
    event.body,
    {
      TurnEnded: ({ turnId }) => [
        ...unless(
          !Record.values(scan.state.run.previews).some((preview) => preview.turnId === turnId),
          "S5",
          event,
          "a previewed message was not settled, retracted or dropped before its turn ended"
        ),
        ...unless(
          Requests.openFromTurn(scan.state.requests, turnId).length === 0,
          "S5",
          event,
          "a request of the turn was still open when the turn ended"
        ),
        ...unless(
          Record.keys(after.conversation.messages).every((id) => Conversation.isVisible(after.conversation, id)),
          "S9",
          event,
          "a settled message is hidden when the turn ends"
        )
      ]
    },
    () => []
  )

const steerNeverQueued: Check = (scan, event) =>
  ThreadEventBody.matchOrElse(
    event.body,
    {
      QueueChanged: ({ items }) =>
        unless(!items.some((item) => scan.steered.has(item.id)), "S6", event, "a steer appeared in the queue")
    },
    () => []
  )

const isOfEarlierTurn = (state: ThreadState.ThreadState, id: MessageId): boolean =>
  Option.match(Record.get(state.conversation.messages, id), {
    onNone: () => false,
    onSome: ({ message }) => message.turnId === null || message.turnId !== state.run.openTurn?.turnId
  })

const retractionScope: Check = (scan, event) =>
  ThreadEventBody.matchOrElse(
    event.body,
    {
      MessagesRetracted: ({ messageIds }) =>
        unless(
          !messageIds.some((id) => isOfEarlierTurn(scan.state, id)),
          "S9",
          event,
          "a retraction names a message outside the open turn"
        )
    },
    () => []
  )

const toolsNamed = (event: ThreadEvent): ReadonlyArray<ToolIdentity> =>
  ThreadEventBody.matchOrElse(
    event.body,
    {
      MessageSettled: ({ message }) => message.parts.flatMap((part) => (part.type === "tool" ? [part.tool] : [])),
      PreviewStreamed: ({ part }) => (part.type === "tool-identity" ? [part.tool] : []),
      RequestOpened: ({ request }) => (Requests.RequestBody.guards.Permission(request.body) ? [request.body.tool] : [])
    },
    () => []
  )

const isRouterWrapper = (tool: ToolIdentity): boolean => tool.name.startsWith("mcp__")

const unwrappedTools: Check = (_scan, event) =>
  toolsNamed(event)
    .filter(isRouterWrapper)
    .flatMap((tool) => violation("S14", event, `tool name ${tool.name} is a wrapper, not the inner tool`))

const checks: ReadonlyArray<Check> = [
  increasingSeq,
  turnStart,
  turnEnd,
  steerNeverQueued,
  retractionScope,
  unwrappedTools
]

const steeredBy = (event: ThreadEvent): ReadonlyArray<MessageId> =>
  ThreadEventBody.matchOrElse(event.body, { TurnSteered: ({ messageId }) => [messageId] }, () => [])

const queuedBy = (event: ThreadEvent): ReadonlyArray<MessageId> =>
  ThreadEventBody.matchOrElse(event.body, { QueueChanged: ({ items }) => items.map((item) => item.id) }, () => [])

const answeredBy = (event: ThreadEvent): ReadonlyArray<MessageId> =>
  ThreadEventBody.matchOrElse(event.body, { TurnStarted: ({ answers }) => answers }, () => [])

const stillWaiting = (scan: Scan, event: ThreadEvent): ReadonlySet<MessageId> =>
  new Set([...scan.queued, ...queuedBy(event)].filter((id) => !answeredBy(event).includes(id)))

const scanned = (scan: Scan, event: ThreadEvent): Scan => {
  const after = ThreadState.apply(scan.state, event)

  return {
    state: after,
    lastSeq: Math.max(scan.lastSeq, event.seq),
    steered: new Set([...scan.steered, ...steeredBy(event)]),
    queued: stillWaiting(scan, event),
    violations: [...scan.violations, ...checks.flatMap((check) => check(scan, event, after))]
  }
}

export const check = (log: ReadonlyArray<ThreadEvent>): ReadonlyArray<Violation> =>
  Array.match(log, {
    onEmpty: () => [],
    onNonEmpty: (events) =>
      Array.reduce(
        events,
        {
          state: ThreadState.empty(Array.headNonEmpty(events).threadId),
          lastSeq: 0,
          steered: new Set<MessageId>(),
          queued: new Set<MessageId>(),
          violations: []
        },
        scanned
      ).violations
  })

const openedIn = (log: ReadonlyArray<ThreadEvent>): ReadonlyArray<RequestId> =>
  log.flatMap((event) =>
    ThreadEventBody.matchOrElse(event.body, { RequestOpened: ({ request }) => [request.id] }, () => [])
  )

export const oneHomeLog = (logs: ReadonlyArray<ReadonlyArray<ThreadEvent>>): ReadonlyArray<RequestId> => {
  const opened = logs.flatMap((log) => Array.dedupe(openedIn(log)))

  return Array.dedupe(opened.filter((id, index) => opened.indexOf(id) !== index))
}
