import { Schema } from "effect"
import { dual } from "effect/Function"
import { CompareGroupId, Instant, MessageId, ShareId } from "./Ids.ts"
import { QuoteRange } from "./MessagePart.ts"
import { PrivacyFloor, Processing } from "./Processing.ts"
import { SettingsValues } from "./Settings.ts"
import { PersistentThreadId } from "./ThreadId.ts"

export const Retention = Schema.Union([
  Schema.TaggedStruct("Indefinite", {}),
  Schema.TaggedStruct("Days", { days: Schema.Natural })
]).pipe(Schema.toTaggedUnion("_tag"))

export type Retention = typeof Retention.Type

export const RedactionPoint = Schema.Literals(["composer", "backend", "off"])

export const ThreadSettings = Schema.Struct({
  instructions: Schema.optionalKey(Schema.String),
  values: SettingsValues,
  privacyFloor: PrivacyFloor,
  redaction: RedactionPoint
})

export type ThreadSettings = typeof ThreadSettings.Type

export const Share = Schema.Struct({ shareId: ShareId, createdAt: Instant, expiresAt: Schema.NullOr(Instant) })

export const ForkOrigin = Schema.Struct({ threadId: PersistentThreadId, atMessageId: MessageId })

export const ThreadCreated = Schema.TaggedStruct("ThreadCreated", {
  forkedFrom: Schema.NullOr(
    Schema.Struct({
      threadId: PersistentThreadId,
      atMessageId: MessageId,
      quote: Schema.optionalKey(QuoteRange)
    })
  ),
  compareGroup: Schema.NullOr(CompareGroupId),
  settings: ThreadSettings
})

export const ThreadRetitled = Schema.TaggedStruct("ThreadRetitled", {
  title: Schema.String,
  by: Schema.Literals(["person", "auto"])
})

export const ThreadSettingsChanged = Schema.TaggedStruct("ThreadSettingsChanged", { settings: ThreadSettings })

export const RetentionChanged = Schema.TaggedStruct("RetentionChanged", { retention: Retention })

export const SharesChanged = Schema.TaggedStruct("SharesChanged", { shares: Schema.Array(Share) })

export const RouteChanged = Schema.TaggedStruct("RouteChanged", { processing: Processing })

export const ThreadDeleted = Schema.TaggedStruct("ThreadDeleted", {})

export const ThreadMetaEvent = Schema.Union([
  ThreadCreated,
  ThreadRetitled,
  ThreadSettingsChanged,
  RetentionChanged,
  SharesChanged,
  RouteChanged,
  ThreadDeleted
]).pipe(Schema.toTaggedUnion("_tag"))

export type ThreadMetaEvent = typeof ThreadMetaEvent.Type

export const ThreadMetaState = Schema.Struct({
  created: Schema.Boolean,
  title: Schema.NullOr(Schema.String),
  forkedFrom: Schema.NullOr(ForkOrigin),
  compareGroup: Schema.NullOr(CompareGroupId),
  settings: Schema.NullOr(ThreadSettings),
  retention: Retention,
  shares: Schema.Array(Share),
  processing: Schema.NullOr(Processing),
  deleted: Schema.Boolean
})

export type ThreadMetaState = typeof ThreadMetaState.Type

export const empty: ThreadMetaState = {
  created: false,
  title: null,
  forkedFrom: null,
  compareGroup: null,
  settings: null,
  retention: Retention.cases.Indefinite.make({}),
  shares: [],
  processing: null,
  deleted: false
}

const withCreation = (state: ThreadMetaState, event: typeof ThreadCreated.Type): ThreadMetaState => ({
  ...state,
  created: true,
  forkedFrom:
    event.forkedFrom === null
      ? null
      : { threadId: event.forkedFrom.threadId, atMessageId: event.forkedFrom.atMessageId },
  compareGroup: event.compareGroup,
  settings: event.settings
})

export const apply: {
  (event: ThreadMetaEvent): (state: ThreadMetaState) => ThreadMetaState
  (state: ThreadMetaState, event: ThreadMetaEvent): ThreadMetaState
} = dual(2, (state: ThreadMetaState, event: ThreadMetaEvent): ThreadMetaState =>
  ThreadMetaEvent.match(event, {
    ThreadCreated: (creation) => withCreation(state, creation),
    ThreadRetitled: ({ title }) => ({ ...state, title }),
    ThreadSettingsChanged: ({ settings }) => ({ ...state, settings }),
    RetentionChanged: ({ retention }) => ({ ...state, retention }),
    SharesChanged: ({ shares }) => ({ ...state, shares }),
    RouteChanged: ({ processing }) => ({ ...state, processing }),
    ThreadDeleted: () => ({ ...state, deleted: true })
  })
)
