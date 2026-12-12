import { Array, Data } from "effect"
import { AnswerPart } from "../answer/AnswerPart.ts"
import type { Turn } from "./Conversation.ts"
import { ConversationEvent } from "./ConversationEvent.ts"

export type TurnHistory = Data.TaggedEnum<{
  Unasked: {}
  Unfinished: { readonly turn: Turn; readonly parts: ReadonlyArray<AnswerPart> }
  Answered: { readonly turn: Turn; readonly parts: ReadonlyArray<AnswerPart> }
  Failed: { readonly turn: Turn; readonly parts: ReadonlyArray<AnswerPart> }
}>

const TurnHistoryCase = Data.taggedEnum<TurnHistory>()

const ended = ({ turn, parts }: { readonly turn: Turn; readonly parts: ReadonlyArray<AnswerPart> }) =>
  Array.some(parts, AnswerPart.guards.Failed)
    ? TurnHistoryCase.Failed({ turn, parts })
    : TurnHistoryCase.Answered({ turn, parts })

const whileUnfinished = (
  history: TurnHistory,
  next: (unfinished: { readonly turn: Turn; readonly parts: ReadonlyArray<AnswerPart> }) => TurnHistory
) =>
  TurnHistoryCase.$match(history, {
    Unasked: () => history,
    Unfinished: next,
    Answered: () => history,
    Failed: () => history
  })

const step = (history: TurnHistory, event: ConversationEvent): TurnHistory =>
  ConversationEvent.match(event, {
    TurnAsked: ({ turn }) => TurnHistoryCase.Unfinished({ turn, parts: [] }),
    SessionStarted: () => history,
    PartAnswered: ({ part }) =>
      whileUnfinished(history, ({ turn, parts }) => TurnHistoryCase.Unfinished({ turn, parts: Array.append(parts, part) })),
    TurnEnded: () => whileUnfinished(history, ended)
  })

export const TurnHistory = {
  $match: TurnHistoryCase.$match,

  $is: TurnHistoryCase.$is,

  of: (events: ReadonlyArray<ConversationEvent>): TurnHistory => Array.reduce(events, TurnHistoryCase.Unasked(), step)
}
