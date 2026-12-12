import { Schema } from "effect"
import { dual } from "effect/Function"

export const ProviderRetention = Schema.Union([
  Schema.TaggedStruct("None", {}),
  Schema.TaggedStruct("Days", { days: Schema.Natural }),
  Schema.TaggedStruct("Unknown", {})
]).pipe(Schema.toTaggedUnion("_tag"))

export const Processing = Schema.Union([
  Schema.TaggedStruct("Device", {}),
  Schema.TaggedStruct("SelfHosted", { host: Schema.String }),
  Schema.TaggedStruct("Provider", { name: Schema.String, retention: ProviderRetention, trainsOnData: Schema.Boolean })
]).pipe(Schema.toTaggedUnion("_tag"))

export type Processing = typeof Processing.Type

export const PrivacyFloor = Schema.Literals([
  "device",
  "self-hosted",
  "provider-no-retention",
  "provider-no-training",
  "any"
])

export type PrivacyFloor = typeof PrivacyFloor.Type

const anyRoute = 4

type Provider = typeof Processing.cases.Provider.Type

const providerRank = (provider: Provider): number =>
  provider.trainsOnData
    ? anyRoute
    : ProviderRetention.match(provider.retention, { None: () => 2, Days: () => 3, Unknown: () => anyRoute })

export const rank = (processing: Processing): number =>
  Processing.match(processing, { Device: () => 0, SelfHosted: () => 1, Provider: providerRank })

const floorRanks: Readonly<Record<PrivacyFloor, number>> = {
  device: 0,
  "self-hosted": 1,
  "provider-no-retention": 2,
  "provider-no-training": 3,
  any: anyRoute
}

export const floorRank = (floor: PrivacyFloor): number => floorRanks[floor]

export const within: {
  (floor: PrivacyFloor): (processing: Processing) => boolean
  (processing: Processing, floor: PrivacyFloor): boolean
} = dual(2, (processing: Processing, floor: PrivacyFloor): boolean => rank(processing) <= floorRank(floor))
