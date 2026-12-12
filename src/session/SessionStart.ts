import type { Options } from "@anthropic-ai/claude-agent-sdk"
import { Schema } from "effect"
import { SessionId } from "../conversation/Conversation.ts"
import { Anchor } from "../thread/Thread.ts"

export const SessionStart = Schema.TaggedUnion({
  Fresh: {},
  Resume: { session: SessionId },
  ResumeAt: { anchor: Anchor },
  Fork: { anchor: Anchor }
})

export type SessionStart = typeof SessionStart.Type

export const resumeOptions = (start: SessionStart): Pick<Options, "resume" | "resumeSessionAt" | "forkSession"> =>
  SessionStart.match(start, {
    Fresh: () => ({}),
    Resume: ({ session }) => ({ resume: session }),
    ResumeAt: ({ anchor }) => ({ resume: anchor.session, resumeSessionAt: anchor.entry }),
    Fork: ({ anchor }) => ({ resume: anchor.session, resumeSessionAt: anchor.entry, forkSession: true })
  })
