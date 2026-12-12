import { Ids, Rpcs } from "@chat-primitives/core/protocol"
import { BunHttpServer } from "@effect/platform-bun"
import { timingSafeEqual } from "node:crypto"
import { Effect, Layer, Option, Redacted, Schema } from "effect"
import { HttpRouter, HttpServerRequest, HttpServerResponse } from "effect/http"
import { RpcSerialization, RpcServer } from "effect/rpc"
import { ByteRanges } from "./ByteRanges.ts"
import { ChatFiles } from "./ChatFiles.ts"
import { ChatHandlers } from "./ChatHandlers.ts"
import { ChatServerConfig } from "./ChatServerConfig.ts"
import { FileAccess } from "./FileAccess.ts"

const BearerHeader = Schema.TemplateLiteralParser(["Bearer ", Schema.String])

const decodeBearer = Schema.decodeUnknownOption(BearerHeader)

const decodeFileId = Schema.decodeUnknownOption(Ids.FileId)

const fileHeaders = { "content-security-policy": "sandbox", "x-content-type-options": "nosniff", "accept-ranges": "bytes" }

const unauthorized = HttpServerResponse.text("Unauthorized", { status: 401 })

const notFound = HttpServerResponse.text("Not found", { status: 404 })

const sameSecret = (offered: string, expected: Redacted.Redacted<string>) => {
  const known = Buffer.from(Redacted.value(expected))
  const given = Buffer.from(offered)

  return given.length === known.length && timingSafeEqual(given, known)
}

const queryParam = (request: HttpServerRequest.HttpServerRequest, name: string) =>
  Option.fromNullishOr(new URL(request.url, "http://assistant").searchParams.get(name))

const offeredToken = (request: HttpServerRequest.HttpServerRequest) =>
  Option.orElse(
    Option.map(decodeBearer(request.headers["authorization"]), ([, token]) => token),
    () => queryParam(request, "access_token")
  )

const fileResponse = (file: { readonly mediaType: string; readonly bytes: Uint8Array }, range: string | undefined) =>
  Option.match(ByteRanges.requested(range, file.bytes.length), {
    onNone: () => HttpServerResponse.uint8Array(file.bytes, { contentType: file.mediaType, headers: fileHeaders }),
    onSome: ({ start, end }) =>
      HttpServerResponse.uint8Array(file.bytes.subarray(start, end + 1), {
        status: 206,
        contentType: file.mediaType,
        headers: { ...fileHeaders, "content-range": `bytes ${start}-${end}/${file.bytes.length}` }
      })
  })

const rpcRoutes = Layer.effectDiscard(Effect.gen(function*() {
  const router = yield* HttpRouter.HttpRouter
  const config = yield* ChatServerConfig
  const json = yield* RpcServer.toHttpEffectWebsocket(Rpcs.ChatRpcs).pipe(Effect.provide(RpcSerialization.layerJson))
  const ndjson = yield* RpcServer.toHttpEffectWebsocket(Rpcs.ChatRpcs).pipe(Effect.provide(RpcSerialization.layerNdjson))

  const authorized = <E, R>(handler: Effect.Effect<HttpServerResponse.HttpServerResponse, E, R>) =>
    Effect.gen(function*() {
      const request = yield* HttpServerRequest.HttpServerRequest

      return Option.exists(offeredToken(request), (token) => sameSecret(token, config.token)) ? yield* handler : unauthorized
    })

  yield* router.add("GET", "/rpc", authorized(json))
  yield* router.add("GET", "/rpc/ndjson", authorized(ndjson))
}))

const fileRoute = HttpRouter.add("GET", "/files/:fileId", Effect.gen(function*() {
  const request = yield* HttpServerRequest.HttpServerRequest
  const params = yield* HttpRouter.params
  const files = yield* ChatFiles
  const access = yield* FileAccess
  const fileId = decodeFileId(params["fileId"])
  const token = Option.getOrElse(queryParam(request, "token"), () => "")

  if (Option.isNone(fileId)) return notFound
  if (!(yield* access.allows({ fileId: fileId.value, token }))) return unauthorized

  const file = yield* Effect.option(files.read(fileId.value))

  return Option.match(file, { onNone: () => notFound, onSome: (found) => fileResponse(found, request.headers["range"]) })
}))

export const chatRoutes = HttpRouter.serve(Layer.mergeAll(rpcRoutes, fileRoute).pipe(Layer.provide(ChatHandlers)), { disableLogger: true })

export const ChatServer = Layer.unwrap(Effect.gen(function*() {
  const config = yield* ChatServerConfig

  return chatRoutes.pipe(Layer.provide(BunHttpServer.layer({ hostname: config.hostname, port: config.port })))
}))
