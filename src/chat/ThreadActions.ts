import { type Ids, ThreadList, ThreadMeta, type ThreadEvent, type ThreadState } from "@chat-primitives/core/protocol"
import { Array, type DateTime } from "effect"

const [Done, Shared] = ThreadList.ThreadActionResult.members

export type ThreadActionResult = typeof ThreadList.ThreadActionResult.Type

export type ActionOutcome = { readonly bodies: ReadonlyArray<ThreadEvent.ThreadEventBody>; readonly result: ThreadActionResult }

const done = (bodies: ReadonlyArray<ThreadEvent.ThreadEventBody>): ActionOutcome => ({ bodies, result: Done.make({}) })

const shared = (state: ThreadState.ThreadState, share: typeof ThreadMeta.Share.Type): ActionOutcome => ({
  bodies: [ThreadMeta.SharesChanged.make({ shares: [...state.meta.shares, share] })],
  result: Shared.make({ share, url: `/shares/${share.shareId}` })
})

export const ThreadActions = {
  needsPersistentThread: (action: ThreadList.ThreadAction) => ThreadList.ThreadAction.guards.SetRetention(action) || ThreadList.ThreadAction.guards.Share(action),

  outcome: (
    state: ThreadState.ThreadState,
    action: ThreadList.ThreadAction,
    minted: { readonly shareId: typeof Ids.ShareId.Type; readonly at: DateTime.Utc }
  ): ActionOutcome =>
    ThreadList.ThreadAction.match(action, {
      Rename: ({ title }) => done([ThreadMeta.ThreadRetitled.make({ title, by: "person" })]),
      SetSettings: ({ settings }) => done([ThreadMeta.ThreadSettingsChanged.make({ settings })]),
      SetRetention: ({ retention }) => done([ThreadMeta.RetentionChanged.make({ retention })]),
      Share: ({ expiresAt }) => shared(state, { shareId: minted.shareId, createdAt: minted.at, expiresAt }),
      RevokeShare: ({ shareId }) => done([ThreadMeta.SharesChanged.make({ shares: Array.filter(state.meta.shares, (share) => share.shareId !== shareId) })]),
      Delete: () => done([ThreadMeta.ThreadDeleted.make({})])
    })
}
