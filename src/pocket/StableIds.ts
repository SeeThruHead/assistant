import { Context, Effect, Layer } from "effect"
import { Digest } from "effect/crypto"

const encoder = new TextEncoder()

const variants = "89ab"

const uuidOfHex = (hex: string) =>
  [
    hex.slice(0, 8),
    hex.slice(8, 12),
    `5${hex.slice(13, 16)}`,
    `${variants.charAt(Number.parseInt(hex.charAt(16), 16) % 4)}${hex.slice(17, 20)}`,
    hex.slice(20, 32)
  ].join("-")

export class StableIds extends Context.Service<StableIds, {
  uuid(name: string): Effect.Effect<string>
}>()("sth-pocket/assistant/pocket/StableIds") {
  static readonly layer = Layer.effect(
    StableIds,
    Effect.gen(function*() {
      const digest = yield* Digest.Digest

      const uuid = (name: string) => digest.digestHex(Digest.sha256, encoder.encode(name)).pipe(Effect.map(uuidOfHex))

      return StableIds.of({ uuid })
    })
  ).pipe(Layer.provide(Digest.layerWebCrypto))
}
