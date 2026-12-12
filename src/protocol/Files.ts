import { Record, Schema } from "effect"
import { dual } from "effect/Function"
import { FileId } from "./Ids.ts"

export const UnavailableReason = Schema.Literals(["deleted", "retention", "thread-deleted"])

export const FileUnavailable = Schema.TaggedStruct("FileUnavailable", {
  fileId: FileId,
  reason: UnavailableReason
})

export const FileEvent = Schema.Union([FileUnavailable]).pipe(Schema.toTaggedUnion("_tag"))

export type FileEvent = typeof FileEvent.Type

export const FilesState = Schema.Struct({
  unavailable: Schema.Record(FileId, UnavailableReason)
})

export type FilesState = typeof FilesState.Type

export const empty: FilesState = { unavailable: {} }

export const apply: {
  (event: FileEvent): (state: FilesState) => FilesState
  (state: FilesState, event: FileEvent): FilesState
} = dual(2, (state: FilesState, event: FileEvent): FilesState =>
  FileEvent.match(event, {
    FileUnavailable: ({ fileId, reason }) => ({ unavailable: Record.set(state.unavailable, fileId, reason) })
  })
)
