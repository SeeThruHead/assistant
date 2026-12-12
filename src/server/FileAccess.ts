import { type Ids } from "@chat-primitives/core/protocol"
import { createHmac, timingSafeEqual } from "node:crypto"
import { Context, DateTime, Duration, Effect, Layer, Option, Schema } from "effect"
import { SecureRandom } from "effect/crypto"

const lifetime = Duration.minutes(5)

const AccessToken = Schema.TemplateLiteralParser([Schema.FiniteFromString, ".", Schema.String])

const decodeToken = Schema.decodeUnknownOption(AccessToken)

const sameText = (left: string, right: string) => left.length === right.length && timingSafeEqual(Buffer.from(left), Buffer.from(right))

export class FileAccess extends Context.Service<FileAccess, {
  grant(fileId: Ids.FileId): Effect.Effect<{ readonly url: string; readonly expiresAt: DateTime.Utc }>
  allows(access: { readonly fileId: Ids.FileId; readonly token: string }): Effect.Effect<boolean>
}>()("sth-pocket/assistant/server/FileAccess") {
  static readonly layer = Layer.effect(
    FileAccess,
    Effect.gen(function*() {
      const random = yield* SecureRandom.SecureRandom
      const key = `${yield* random.uuidV4()}${yield* random.uuidV4()}`

      const signatureOf = (fileId: Ids.FileId, expiresAt: number) => createHmac("sha256", key).update(`${fileId}.${expiresAt}`).digest("hex")

      const grant = Effect.fn("FileAccess.grant")(function*(fileId: Ids.FileId) {
        const expiresAt = DateTime.addDuration(yield* DateTime.now, lifetime)
        const millis = expiresAt.epochMilliseconds
        const token = `${millis}.${signatureOf(fileId, millis)}`

        return { url: `/files/${encodeURIComponent(fileId)}?token=${token}`, expiresAt }
      })

      const allows = Effect.fn("FileAccess.allows")(function*(access: { readonly fileId: Ids.FileId; readonly token: string }) {
        const now = yield* DateTime.now

        return Option.match(decodeToken(access.token), {
          onNone: () => false,
          onSome: ([expiresAt, , signature]) => expiresAt > now.epochMilliseconds && sameText(signature, signatureOf(access.fileId, expiresAt))
        })
      })

      return FileAccess.of({ grant, allows })
    })
  )
}
