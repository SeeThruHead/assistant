import { assert, describe, it } from "@effect/vitest"
import { Arbitrary, Exit, Predicate, Schema } from "effect"
import { Response } from "effect/ai"
import { Grant } from "./Grants.ts"
import { MessagePart } from "./MessagePart.ts"
import { Request } from "./Requests.ts"
import { PreviewPart } from "./Run.ts"
import { Preflight, ServerInfo } from "./ServerInfo.ts"
import { SettingsDescriptor } from "./Settings.ts"
import { ThreadStreamItem } from "./ThreadEvent.ts"
import { ThreadSummary } from "./ThreadList.ts"
import { ThreadState } from "./ThreadState.ts"
import { SendTurn } from "./Rpcs.ts"
import * as EventLog from "./testing/EventLog.ts"

const roundTrips =
  <S extends Schema.Codec<unknown, unknown>>(schema: S) =>
  (value: S["Type"]) =>
    assert.deepStrictEqual(Schema.decodeUnknownSync(schema)(Schema.encodeSync(schema)(value)), value)

const decodes = (schema: Schema.Codec<unknown, unknown>, encoded: unknown): boolean =>
  Exit.isSuccess(Schema.decodeUnknownExit(schema)(encoded))

const notOnTheWire = new Set(["file", "tool-approval-request"])

describe("protocol codecs", () => {
  it.prop("F13: every generated thread log round-trips through its encoded form", [EventLog.arbitrary], ([log]) => {
    log.forEach(roundTrips(ThreadStreamItem))
    roundTrips(ThreadState)(EventLog.replayAll(log))
  })

  it.prop(
    "F13: requests, summaries, grants and server info round-trip",
    [Request, ThreadSummary, Grant, ServerInfo],
    ([request, summary, grant, info]) => {
      roundTrips(Request)(request)
      roundTrips(ThreadSummary)(summary)
      roundTrips(Grant)(grant)
      roundTrips(ServerInfo)(info)
    }
  )

  it.prop(
    "F13: sends, previews, settings and preflight round-trip",
    [SendTurn, SettingsDescriptor, Preflight],
    ([send, settings, preflight]) => {
      roundTrips(SendTurn)(send)
      roundTrips(SettingsDescriptor)(settings)
      roundTrips(Preflight)(preflight)
    }
  )

  it.prop(
    "F13: every effect/ai stream part decodes as a preview part except file and tool-approval-request",
    [Arbitrary.schema(Response.StreamPart())],
    ([part]) => {
      const encoded = Schema.encodeSync(Response.StreamPart())(part)

      assert.strictEqual(decodes(PreviewPart, encoded), !notOnTheWire.has(part.type))
    }
  )

  it.prop(
    "F13: no effect/ai part keeps its provider metadata when decoded as a settled part",
    [Arbitrary.schema(Response.Part())],
    ([part]) => {
      const decoded = Schema.decodeUnknownExit(MessagePart)(Schema.encodeSync(Response.Part())(part))

      assert.isFalse(
        Exit.match(decoded, { onFailure: () => false, onSuccess: (kept) => Predicate.hasProperty(kept, "metadata") })
      )
    }
  )
})
