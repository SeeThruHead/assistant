import { Conversation, type Ids, type MessagePart, ThreadMeta, type ThreadEvent, type ThreadId, type ThreadState } from "@chat-primitives/core/protocol"
import { Array } from "effect"

const defaultSettings: ThreadMeta.ThreadSettings = { values: {}, privacyFloor: "any", redaction: "off" }

const pathTo = (state: ThreadState.ThreadState, leaf: Ids.MessageId) => Conversation.path({ ...state.conversation, activeLeaf: leaf })

export const ThreadForks = {
  defaultSettings,

  pathTo,

  bodies: (fork: {
    readonly source: ThreadState.ThreadState
    readonly sourceId: ThreadId.PersistentThreadId
    readonly atMessageId: Ids.MessageId
    readonly quote: typeof MessagePart.QuoteRange.Type | undefined
  }): ReadonlyArray<ThreadEvent.ThreadEventBody> => [
    ThreadMeta.ThreadCreated.make({
      forkedFrom: { threadId: fork.sourceId, atMessageId: fork.atMessageId, ...(fork.quote === undefined ? {} : { quote: fork.quote }) },
      compareGroup: null,
      settings: fork.source.meta.settings ?? defaultSettings
    }),
    ...Array.map(pathTo(fork.source, fork.atMessageId), (entry) => Conversation.MessageSettled.make({ message: entry.message }))
  ]
}
