import { Schema } from "effect"

const fallback = Schema.optional(Schema.String)

const Action = Schema.TaggedUnion({
  send: { text: Schema.String },
  open: { url: Schema.String }
})

const Place = Schema.Struct({
  name: Schema.String,
  address: Schema.optional(Schema.String),
  rating: Schema.optional(Schema.Finite),
  photoUrl: Schema.optional(Schema.String),
  latitude: Schema.optional(Schema.Finite),
  longitude: Schema.optional(Schema.Finite),
  openNow: Schema.optional(Schema.Boolean),
  url: Schema.optional(Schema.String)
})

const leaves = {
  text: { text: Schema.String, style: Schema.optional(Schema.Literals(["body", "title", "caption"])), fallback },
  markdown: { markdown: Schema.String, fallback },
  chip: { label: Schema.String, tone: Schema.optional(Schema.Literals(["neutral", "good", "warn", "bad"])), fallback },
  keyValue: { rows: Schema.Array(Schema.Struct({ key: Schema.String, value: Schema.String })), fallback },
  image: { url: Schema.String, alt: Schema.String, fallback },
  button: { label: Schema.String, action: Action, fallback },
  placeCard: { place: Place, fallback },
  placeList: { places: Schema.Array(Place), fallback },
  map: {
    pins: Schema.Array(Schema.Struct({ latitude: Schema.Finite, longitude: Schema.Finite, label: Schema.String })),
    fallback
  },
  followUps: { options: Schema.Array(Schema.String), fallback },
  chart: {
    kind: Schema.Literals(["bar", "line"]),
    title: Schema.optional(Schema.String),
    series: Schema.Array(Schema.Struct({
      label: Schema.String,
      points: Schema.Array(Schema.Struct({ x: Schema.String, y: Schema.Finite }))
    })),
    fallback
  }
}

const Leaf = Schema.TaggedUnion(leaves)

export type ViewNode = typeof Leaf.Type | {
  readonly _tag: "stack"
  readonly axis?: "vertical" | "horizontal" | undefined
  readonly children: ReadonlyArray<ViewNode>
  readonly fallback?: string | undefined
}

type ViewNodeEncoded = typeof Leaf.Encoded | {
  readonly _tag: "stack"
  readonly axis?: "vertical" | "horizontal" | undefined
  readonly children: ReadonlyArray<ViewNodeEncoded>
  readonly fallback?: string | undefined
}

const Stack = Schema.TaggedStruct("stack", {
  axis: Schema.optional(Schema.Literals(["vertical", "horizontal"])),
  children: Schema.Array(Schema.suspend((): Schema.Codec<ViewNode, ViewNodeEncoded> => ViewNode)),
  fallback
})

export const ViewNode: Schema.Codec<ViewNode, ViewNodeEncoded> = Schema.Union([Stack, Leaf]).annotate({
  identifier: "ViewNode"
})

export const View = Schema.Struct({
  title: Schema.optional(Schema.String),
  root: ViewNode
})

export type View = typeof View.Type

export const viewJsonSchema = Schema.toJsonSchemaDocument(View)
