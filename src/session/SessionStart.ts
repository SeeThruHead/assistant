import type { Options } from "@anthropic-ai/claude-agent-sdk"
import { Schema } from "effect"
import { SessionId } from "../conversation/Conversation.ts"
import { ClientMessageId } from "../protocol/ChatProtocol.ts"
import { Anchor } from "../thread/Thread.ts"

export const SessionStart = Schema.TaggedUnion({
  Fresh: {},
  Resume: { session: SessionId },
  ResumeAt: { anchor: Anchor, dropsTurn: Schema.optional(ClientMessageId) },
  Fork: { anchor: Anchor, dropsTurn: Schema.optional(ClientMessageId) }
})

export type SessionStart = typeof SessionStart.Type

const dropping = (dropsTurn: ClientMessageId | undefined) => (dropsTurn === undefined ? {} : { resumeDropsTurn: dropsTurn })

export const resumeOptions = (
  start: SessionStart
): Pick<Options, "resume" | "resumeSessionAt" | "resumeDropsTurn" | "forkSession"> =>
  SessionStart.match(start, {
    Fresh: () => ({}),
    Resume: ({ session }) => ({ resume: session }),
    ResumeAt: ({ anchor, dropsTurn }) => ({ resume: anchor.session, resumeSessionAt: anchor.entry, ...dropping(dropsTurn) }),
    Fork: ({ anchor, dropsTurn }) => ({
      resume: anchor.session,
      resumeSessionAt: anchor.entry,
      forkSession: true,
      ...dropping(dropsTurn)
    })
  })
