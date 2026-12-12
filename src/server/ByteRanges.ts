import { Option, Schema } from "effect"

export type ByteRange = { readonly start: number; readonly end: number }

const RangeHeader = Schema.TemplateLiteralParser(["bytes=", Schema.FiniteFromString, "-", Schema.Union([Schema.FiniteFromString, Schema.Literal("")])])

const decodeRange = Schema.decodeUnknownOption(RangeHeader)

const clamped = (size: number, [, start, , end]: typeof RangeHeader.Type): Option.Option<ByteRange> => {
  const last = end === "" ? size - 1 : Math.min(end, size - 1)

  if (start > last) return Option.none()

  return Option.some({ start, end: last })
}

export const ByteRanges = {
  requested: (header: string | undefined, size: number): Option.Option<ByteRange> =>
    Option.flatMap(decodeRange(header), (parsed) => clamped(size, parsed))
}
