import { Actor, Conversation, Ids, Message, MessagePart, Run, ThreadEvent, Usage } from "@chat-primitives/core/protocol"
import { Array, Data, type DateTime, Match, Option, Predicate, Record, Schema } from "effect"
import { Response } from "effect/ai"
import { ToolIdentities } from "../tools/ToolIdentities.ts"

const [PersonAuthor, AgentAuthor, AppAuthor, SystemAuthor] = Message.Author.members

const [Succeeded, Failed, , Interrupted] = MessagePart.ToolStatus.members

const [CompletedOutcome, , FailedOutcome, LimitReachedOutcome] = Run.TurnOutcome.members

const [, , , ToolProgressSignal] = ThreadEvent.ThreadSignalBody.members

const assistantAuthor = AgentAuthor.make({ agentId: Ids.AgentId.make("assistant"), name: "Assistant" })

const topLevel = { parent_tool_use_id: Schema.Null }

const TextBlock = Schema.Struct({ type: Schema.Literal("text"), text: Schema.String })

const ThinkingBlock = Schema.Struct({ type: Schema.Literal("thinking"), thinking: Schema.String })

const RedactedThinkingBlock = Schema.Struct({ type: Schema.Literal("redacted_thinking") })

const ToolUseBlock = Schema.Struct({ type: Schema.Literal("tool_use"), id: Ids.ToolCallId, name: Schema.NonEmptyString, input: Schema.Unknown })

const ToolResultBlock = Schema.Struct({
  type: Schema.Literal("tool_result"),
  tool_use_id: Ids.ToolCallId,
  is_error: Schema.optional(Schema.Boolean),
  content: Schema.optional(Schema.Unknown)
})

const AnyBlock = Schema.Struct({ type: Schema.String })

const AssistantBlock = Schema.Union([TextBlock, ThinkingBlock, RedactedThinkingBlock, ToolUseBlock, AnyBlock])

const SdkFrame = Schema.Union([
  Schema.Struct({
    type: Schema.Literal("stream_event"),
    ...topLevel,
    event: Schema.Union([
      Schema.Struct({ type: Schema.Literal("message_start"), message: Schema.Struct({ id: Ids.MessageId }) }),
      Schema.Struct({
        type: Schema.Literal("content_block_delta"),
        index: Schema.Int,
        delta: Schema.Struct({ type: Schema.Literal("text_delta"), text: Schema.String })
      })
    ])
  }),
  Schema.Struct({
    type: Schema.Literal("assistant"),
    ...topLevel,
    uuid: Ids.MessageId,
    user_message_uuid: Schema.optional(Ids.MessageId),
    supersedes: Schema.optional(Schema.Array(Ids.MessageId)),
    message: Schema.Struct({ id: Schema.optional(Ids.MessageId), content: Schema.Array(AssistantBlock) })
  }),
  Schema.Struct({
    type: Schema.Literal("user"),
    ...topLevel,
    message: Schema.Struct({ content: Schema.Union([Schema.String, Schema.Array(Schema.Union([ToolResultBlock, AnyBlock]))]) })
  }),
  Schema.Struct({
    type: Schema.Literal("system"),
    subtype: Schema.Literal("elicitation_complete"),
    elicitation_id: Schema.String
  }),
  Schema.Struct({
    type: Schema.Literal("tool_progress"),
    ...topLevel,
    tool_use_id: Ids.ToolCallId,
    elapsed_time_seconds: Schema.Finite
  }),
  Schema.Struct({
    type: Schema.Literal("result"),
    subtype: Schema.String,
    is_error: Schema.Boolean,
    result: Schema.optional(Schema.String),
    errors: Schema.optional(Schema.Array(Schema.String)),
    usage: Schema.optional(Schema.Struct({
      input_tokens: Schema.Finite,
      output_tokens: Schema.Finite,
      cache_read_input_tokens: Schema.optional(Schema.NullOr(Schema.Finite)),
      cache_creation_input_tokens: Schema.optional(Schema.NullOr(Schema.Finite))
    })),
    total_cost_usd: Schema.optional(Schema.Finite)
  })
]).pipe(Schema.toTaggedUnion("type"))

type SdkFrame = typeof SdkFrame.Type

type AssistantFrame = Extract<SdkFrame, { readonly type: "assistant" }>

type UserFrame = Extract<SdkFrame, { readonly type: "user" }>

type ResultFrame = Extract<SdkFrame, { readonly type: "result" }>

const decodeFrame = Schema.decodeUnknownOption(SdkFrame)

const isToolUse = Schema.is(ToolUseBlock)

const isToolResult = Schema.is(ToolResultBlock)

const isText = Schema.is(TextBlock)

const isThinking = Schema.is(ThinkingBlock)

const isRedactedThinking = Schema.is(RedactedThinkingBlock)

type OpenCall = { readonly toolCallId: Ids.ToolCallId; readonly tool: MessagePart.ToolIdentity; readonly params: unknown }

type DraftPart = Data.TaggedEnum<{
  Settled: { readonly part: MessagePart.MessagePart }
  Open: { readonly call: OpenCall }
}>

const DraftPart = Data.taggedEnum<DraftPart>()

type PendingReply = { readonly id: Ids.MessageId; readonly parentId: Ids.MessageId | null; readonly parts: ReadonlyArray<DraftPart> }

export type SteerDraft = { readonly parts: Array.NonEmptyReadonlyArray<MessagePart.UserPart>; readonly author: Message.Author }

export type TurnEnd = {
  readonly outcome: Run.TurnOutcome
  readonly usage: Option.Option<Usage.Usage>
  readonly totalCostUsd: Option.Option<number>
}

export type TurnFrames = {
  readonly turnId: Ids.TurnId
  readonly chainEnd: Ids.MessageId | null
  readonly previews: ReadonlyArray<Ids.MessageId>
  readonly pending: ReadonlyArray<PendingReply>
  readonly steers: Record<Ids.MessageId, SteerDraft>
  readonly settled: ReadonlyArray<Ids.MessageId>
  readonly parents: Record<Ids.MessageId, Ids.MessageId | null>
}

export type Translated = {
  readonly bodies: ReadonlyArray<ThreadEvent.ThreadEventBody>
  readonly signals: ReadonlyArray<typeof ThreadEvent.ThreadSignalBody.Type>
  readonly ended: Option.Option<TurnEnd>
  readonly completedElicitations: ReadonlyArray<string>
  readonly supersededOutsideTurn: ReadonlyArray<Ids.MessageId>
}

const nothing: Translated = { bodies: [], signals: [], ended: Option.none(), completedElicitations: [], supersededOutsideTurn: [] }

type SettledLink = { readonly id: Ids.MessageId; readonly parentId: Ids.MessageId | null }

const settling = (frames: TurnFrames, links: ReadonlyArray<SettledLink>): TurnFrames => ({
  ...frames,
  settled: Array.appendAll(frames.settled, Array.map(links, (link) => link.id)),
  parents: { ...frames.parents, ...Record.fromEntries(Array.map(links, (link) => [link.id, link.parentId] as const)) }
})

const emitting = (bodies: ReadonlyArray<ThreadEvent.ThreadEventBody>): Translated => ({ ...nothing, bodies })

const draftPartOf = (block: typeof AssistantBlock.Type): Option.Option<DraftPart> => {
  if (isText(block)) return Option.some(DraftPart.Settled({ part: { type: "text", text: block.text } }))
  if (isThinking(block)) return Option.some(DraftPart.Settled({ part: { type: "reasoning", text: block.thinking, redacted: false } }))
  if (isRedactedThinking(block)) return Option.some(DraftPart.Settled({ part: { type: "reasoning", text: "", redacted: true } }))
  if (isToolUse(block)) {
    return Option.some(DraftPart.Open({ call: { toolCallId: block.id, tool: ToolIdentities.of(block.name, block.input), params: block.input } }))
  }

  return Option.none()
}

const isOpen = DraftPart.$is("Open")

const PendingReplies = {
  isOpen: (reply: PendingReply) => Array.some(reply.parts, isOpen)
}

const toolPart = (call: OpenCall, status: typeof MessagePart.ToolStatus.Type): MessagePart.MessagePart => ({
  type: "tool",
  toolCallId: call.toolCallId,
  tool: call.tool,
  params: call.params,
  status
})

const settledPart = (status: (call: OpenCall) => typeof MessagePart.ToolStatus.Type) =>
  DraftPart.$match({
    Settled: ({ part }) => part,
    Open: ({ call }) => toolPart(call, status(call))
  })

const settleReply = (frames: TurnFrames, reply: PendingReply, at: DateTime.Utc, aborted: boolean): ThreadEvent.ThreadEventBody =>
  Conversation.MessageSettled.make({
    message: {
      id: reply.id,
      parentId: reply.parentId,
      turnId: frames.turnId,
      author: assistantAuthor,
      parts: Array.map(reply.parts, settledPart(() => Interrupted.make({}))),
      createdAt: at,
      aborted
    }
  })

const dropPreview = (frames: TurnFrames, apiId: Ids.MessageId | undefined): readonly [TurnFrames, ReadonlyArray<ThreadEvent.ThreadEventBody>] => {
  if (apiId === undefined || !Array.contains(frames.previews, apiId)) return [frames, []]

  return [
    { ...frames, previews: Array.filter(frames.previews, (id) => id !== apiId) },
    [Run.PreviewDropped.make({ messageIds: [apiId], reason: "superseded" })]
  ]
}

const steerTaken = (frames: TurnFrames, frame: AssistantFrame, at: DateTime.Utc): readonly [TurnFrames, ReadonlyArray<ThreadEvent.ThreadEventBody>] => {
  const steer = Option.flatMap(Option.fromNullishOr(frame.user_message_uuid), (id) =>
    Option.map(Record.get(frames.steers, id), (draft) => ({ id, draft })))

  return Option.match(steer, {
    onNone: () => [frames, []],
    onSome: ({ id, draft }) => [
      settling({ ...frames, chainEnd: id, steers: Record.remove(frames.steers, id) }, [{ id, parentId: frames.chainEnd }]),
      [Conversation.MessageSettled.make({
        message: {
          id,
          parentId: frames.chainEnd,
          turnId: frames.turnId,
          author: draft.author,
          parts: draft.parts,
          createdAt: at,
          aborted: false
        }
      })]
    ]
  })
}

const onAssistant = (before: TurnFrames, frame: AssistantFrame, at: DateTime.Utc): readonly [TurnFrames, Translated] => {
  const [frames, steered] = steerTaken(before, frame, at)
  const [next, translated] = replyOf(frames, frame, at)

  return [next, { ...translated, bodies: [...steered, ...translated.bodies] }]
}

const survivingAncestor = (frames: TurnFrames, removed: ReadonlyArray<Ids.MessageId>, id: Ids.MessageId | null): Ids.MessageId | null =>
  id !== null && Array.contains(removed, id) ? survivingAncestor(frames, removed, frames.parents[id] ?? null) : id

const superseding = (frames: TurnFrames, frame: AssistantFrame): readonly [TurnFrames, Translated] => {
  const named = frame.supersedes ?? []
  const pendingIds = Array.map(frames.pending, (reply) => reply.id)
  const settledInTurn = Array.filter(named, (id) => Record.has(frames.parents, id))
  const removed = [...settledInTurn, ...Array.filter(named, (id) => Array.contains(pendingIds, id))]
  const outside = Array.filter(named, (id) => !Array.contains(removed, id))
  const retracted = Array.match(settledInTurn, {
    onEmpty: () => [],
    onNonEmpty: (messageIds) => [Conversation.MessagesRetracted.make({ messageIds, reason: "superseded" })]
  })

  return [
    {
      ...frames,
      chainEnd: survivingAncestor(frames, removed, frames.chainEnd),
      pending: Array.filter(frames.pending, (reply) => !Array.contains(removed, reply.id)),
      settled: Array.filter(frames.settled, (id) => !Array.contains(removed, id)),
      parents: Record.filter(frames.parents, (_, id) => !Array.contains(removed, id))
    },
    { ...emitting(retracted), supersededOutsideTurn: outside }
  ]
}

const replyOf = (before: TurnFrames, frame: AssistantFrame, at: DateTime.Utc): readonly [TurnFrames, Translated] => {
  const [frames, superseded] = superseding(before, frame)
  const parts = Array.getSomes(Array.map(frame.message.content, draftPartOf))
  const reply: PendingReply = { id: frame.uuid, parentId: frames.chainEnd, parts }
  const [withoutPreview, dropped] = dropPreview({ ...frames, chainEnd: frame.uuid }, frame.message.id)

  if (PendingReplies.isOpen(reply)) {
    return [
      { ...withoutPreview, pending: Array.append(withoutPreview.pending, reply) },
      { ...superseded, bodies: [...superseded.bodies, ...dropped] }
    ]
  }

  return [
    settling(withoutPreview, [reply]),
    { ...superseded, bodies: [...superseded.bodies, ...dropped, settleReply(frames, reply, at, false)] }
  ]
}

const statusOfResult = (result: typeof ToolResultBlock.Type): typeof MessagePart.ToolStatus.Type =>
  result.is_error === true ? Failed.make({ error: result.content ?? null }) : Succeeded.make({ result: result.content ?? null })

const withResult = (results: ReadonlyArray<typeof ToolResultBlock.Type>) =>
  DraftPart.$match({
    Settled: (settled): DraftPart => settled,
    Open: (open): DraftPart =>
      Option.match(Array.findFirst(results, (result) => result.tool_use_id === open.call.toolCallId), {
        onNone: () => open,
        onSome: (result) => DraftPart.Settled({ part: toolPart(open.call, statusOfResult(result)) })
      })
  })

const onUser = (frames: TurnFrames, frame: UserFrame, at: DateTime.Utc): readonly [TurnFrames, Translated] => {
  const results = Predicate.isString(frame.message.content) ? [] : Array.filter(frame.message.content, isToolResult)
  const updated = Array.map(frames.pending, (reply) => ({ ...reply, parts: Array.map(reply.parts, withResult(results)) }))
  const stillOpen = Array.filter(updated, PendingReplies.isOpen)
  const complete = Array.filter(updated, (reply) => !PendingReplies.isOpen(reply))

  return [
    settling({ ...frames, pending: stillOpen }, complete),
    emitting(Array.map(complete, (reply) => settleReply(frames, reply, at, false)))
  ]
}

const limitOf = (subtype: string): Option.Option<typeof Run.LimitKind.Type> =>
  Match.value(subtype).pipe(
    Match.when("error_max_turns", () => Option.some("modelSteps" as const)),
    Match.when("error_max_budget_usd", () => Option.some("budget" as const)),
    Match.orElse(() => Option.none())
  )

const failureOf = (frame: ResultFrame) =>
  Option.getOrElse(
    Option.orElse(Option.map(Option.fromNullishOr(frame.errors), Array.join("; ")), () => Option.fromNullishOr(frame.result)),
    () => "The agent stopped with an error."
  )

const outcomeOf = (frame: ResultFrame): Run.TurnOutcome => {
  if (!frame.is_error) return CompletedOutcome.make({})

  return Option.match(limitOf(frame.subtype), {
    onNone: () => FailedOutcome.make({ message: failureOf(frame), retryable: false }),
    onSome: (limit) => LimitReachedOutcome.make({ limit })
  })
}

const usageOf = (frame: ResultFrame): Option.Option<Usage.Usage> =>
  Option.map(Option.fromNullishOr(frame.usage), (usage) => ({
    inputTokens: Math.max(0, Math.round(usage.input_tokens)),
    outputTokens: Math.max(0, Math.round(usage.output_tokens)),
    cacheReadTokens: Math.max(0, Math.round(usage.cache_read_input_tokens ?? 0)),
    cacheWriteTokens: Math.max(0, Math.round(usage.cache_creation_input_tokens ?? 0))
  }))

const discardedPreviews = (frames: TurnFrames): ReadonlyArray<ThreadEvent.ThreadEventBody> =>
  Array.match(frames.previews, {
    onEmpty: () => [],
    onNonEmpty: (messageIds) => [Run.PreviewDropped.make({ messageIds, reason: "discarded" })]
  })

const onResult = (frames: TurnFrames, frame: ResultFrame, at: DateTime.Utc): readonly [TurnFrames, Translated] => [
  settling({ ...frames, pending: [], previews: [] }, frames.pending),
  {
    ...nothing,
    bodies: [...Array.map(frames.pending, (reply) => settleReply(frames, reply, at, true)), ...discardedPreviews(frames)],
    ended: Option.some({ outcome: outcomeOf(frame), usage: usageOf(frame), totalCostUsd: Option.fromNullishOr(frame.total_cost_usd) })
  }
]

const translate = (frames: TurnFrames, frame: SdkFrame, at: DateTime.Utc): readonly [TurnFrames, Translated] =>
  SdkFrame.match(frame, {
    stream_event: ({ event }) =>
      Match.value(event).pipe(
        Match.discriminatorsExhaustive("type")({
          message_start: ({ message }): readonly [TurnFrames, Translated] => [
            { ...frames, previews: Array.append(frames.previews, message.id) },
            emitting([Run.PreviewStarted.make({ messageId: message.id, turnId: frames.turnId, parentId: frames.chainEnd, author: assistantAuthor })])
          ],
          content_block_delta: ({ index, delta }): readonly [TurnFrames, Translated] =>
            Option.match(Array.last(frames.previews), {
              onNone: () => [frames, nothing],
              onSome: (messageId) => [
                frames,
                emitting([Run.PreviewStreamed.make({
                  messageId,
                  part: Response.makePart("text-delta", { id: `${index}`, delta: delta.text })
                })])
              ]
            })
        })
      ),
    assistant: (assistant) => onAssistant(frames, assistant, at),
    system: ({ elicitation_id }): readonly [TurnFrames, Translated] => [frames, { ...nothing, completedElicitations: [elicitation_id] }],
    user: (user) => onUser(frames, user, at),
    tool_progress: (progress): readonly [TurnFrames, Translated] => [
      frames,
      {
        ...nothing,
        signals: [ToolProgressSignal.make({
          toolCallId: progress.tool_use_id,
          elapsedMs: Math.max(0, Math.round(progress.elapsed_time_seconds * 1000))
        })]
      }
    ],
    result: (result) => onResult(frames, result, at)
  })

const authorOf = (initiator: Actor.Initiator): Message.Author =>
  Match.valueTags(initiator, {
    Person: ({ userId }) => PersonAuthor.make({ userId }),
    Agent: ({ agentId }) => AgentAuthor.make({ agentId }),
    App: ({ toolCallId, serverName }) => AppAuthor.make({ toolCallId, serverName }),
    Schedule: () => SystemAuthor.make({}),
    Trigger: () => SystemAuthor.make({}),
    Import: () => SystemAuthor.make({}),
    System: () => SystemAuthor.make({})
  })

export const TurnTranslator = {
  start: (turn: { readonly turnId: Ids.TurnId; readonly chainEnd: Ids.MessageId | null; readonly steers: Record<Ids.MessageId, SteerDraft> }): TurnFrames => ({
    turnId: turn.turnId,
    chainEnd: turn.chainEnd,
    previews: [],
    pending: [],
    steers: turn.steers,
    settled: [],
    parents: {}
  }),

  abandoned: (frames: TurnFrames, at: DateTime.Utc): ReadonlyArray<ThreadEvent.ThreadEventBody> => [
    ...Array.map(frames.pending, (reply) => settleReply(frames, reply, at, true)),
    ...discardedPreviews(frames)
  ],

  step: (frames: TurnFrames, raw: unknown, at: DateTime.Utc): readonly [TurnFrames, Translated] =>
    Option.match(decodeFrame(raw), {
      onNone: () => [frames, nothing],
      onSome: (frame) => translate(frames, frame, at)
    }),

  authorOf
}
