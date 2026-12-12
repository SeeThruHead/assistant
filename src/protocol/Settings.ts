import { Schema } from "effect"
import { ChoiceId } from "./Ids.ts"

export const Choice = Schema.Struct({
  id: ChoiceId,
  label: Schema.String,
  description: Schema.optionalKey(Schema.String),
  meta: Schema.optionalKey(Schema.Record(Schema.String, Schema.String))
})

export const SettingsValues = Schema.Record(
  Schema.String,
  Schema.Union([Schema.String, Schema.Boolean, Schema.Finite, Schema.Array(Schema.String)])
)

export type SettingsValues = typeof SettingsValues.Type

export const SettingsField = Schema.Union([
  Schema.TaggedStruct("Select", {
    id: Schema.String,
    label: Schema.String,
    options: Schema.Array(Choice),
    default: Schema.String
  }),
  Schema.TaggedStruct("Toggle", { id: Schema.String, label: Schema.String, default: Schema.Boolean }),
  Schema.TaggedStruct("Chips", {
    id: Schema.String,
    label: Schema.String,
    options: Schema.Array(Choice),
    default: Schema.Array(Schema.String)
  }),
  Schema.TaggedStruct("Text", {
    id: Schema.String,
    label: Schema.String,
    default: Schema.String,
    multiline: Schema.Boolean
  }),
  Schema.TaggedStruct("Number", {
    id: Schema.String,
    label: Schema.String,
    default: Schema.Finite,
    min: Schema.optionalKey(Schema.Finite),
    max: Schema.optionalKey(Schema.Finite),
    step: Schema.optionalKey(Schema.Finite)
  })
]).pipe(Schema.toTaggedUnion("_tag"))

export const SettingsDescriptor = Schema.Struct({
  fields: Schema.Array(SettingsField),
  presets: Schema.Array(Schema.Struct({ id: Schema.String, label: Schema.String, values: SettingsValues }))
})
