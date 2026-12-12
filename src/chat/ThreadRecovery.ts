import { Requests, Run, type ThreadEvent, type ThreadState } from "@chat-primitives/core/protocol"
import { Array, Option, Record } from "effect"

const [, InterruptedOutcome] = Run.TurnOutcome.members

const openRequestIds = (state: ThreadState.ThreadState) =>
  Array.map(Array.filter(Record.values(state.requests.entries), Requests.isOpen), (entry) => entry.request.id)

const droppedPreviews = (state: ThreadState.ThreadState): ReadonlyArray<ThreadEvent.ThreadEventBody> =>
  Array.match(Record.keys(state.run.previews), {
    onEmpty: () => [],
    onNonEmpty: (messageIds) => [Run.PreviewDropped.make({ messageIds, reason: "discarded" })]
  })

const interruptedTurn = (state: ThreadState.ThreadState): ReadonlyArray<ThreadEvent.ThreadEventBody> =>
  Option.match(Option.fromNullishOr(state.run.openTurn), {
    onNone: () => [],
    onSome: ({ turnId }) => [...droppedPreviews(state), Run.TurnEnded.make({ turnId, outcome: InterruptedOutcome.make({ by: "system" }) })]
  })

const hasQueueToRun = (state: ThreadState.ThreadState) => state.run.queue.length > 0 && !state.run.queueHeld

export const ThreadRecovery = {
  leftOpen: (state: ThreadState.ThreadState) => {
    const requestIds = openRequestIds(state)

    return {
      requests: requestIds.length,
      bodies: [
        ...Array.map(requestIds, (requestId) => Requests.RequestWithdrawn.make({ requestId, reason: "interrupted" })),
        ...interruptedTurn(state)
      ]
    }
  },

  needsWork: (thread: { readonly state: ThreadState.ThreadState; readonly pendingSteers: number }) => {
    if (thread.state.run.openTurn !== null) return true
    if (thread.pendingSteers > 0) return true
    if (openRequestIds(thread.state).length > 0) return true

    return hasQueueToRun(thread.state)
  }
}
