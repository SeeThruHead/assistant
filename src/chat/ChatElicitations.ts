import { Ids, Requests } from "@chat-primitives/core/protocol"
import { Array, type DateTime, Match, Option, Record, Schema } from "effect"
import { ElicitationDecision, type ElicitationRequest } from "../session/SessionRequests.ts"

const [TurnOrigin] = Requests.RequestOrigin.members

const [, , , FormBody, SignInBody, SecretBody] = Requests.RequestBody.members

const WriteOnlyString = Schema.Struct({ type: Schema.Literal("string"), writeOnly: Schema.Literal(true), title: Schema.optional(Schema.String) })

const SecretSchema = Schema.Struct({ properties: Schema.Record(Schema.String, Schema.Unknown) })

const decodeSecretSchema = Schema.decodeUnknownOption(SecretSchema)

const decodeWriteOnly = Schema.decodeUnknownOption(WriteOnlyString)

const ElicitedContent = Schema.Record(Schema.String, Schema.Union([Schema.String, Schema.Number, Schema.Boolean, Schema.Array(Schema.String)]))

const decodeContent = Schema.decodeUnknownOption(ElicitedContent)

export const Elicitation = Schema.TaggedUnion({
  Secret: { key: Schema.String, label: Schema.String, reason: Schema.String },
  SignIn: { message: Schema.String, url: Schema.String, serverName: Schema.String, elicitationId: Schema.optional(Schema.String) },
  Form: { title: Schema.optional(Schema.String), message: Schema.String, schema: Schema.Json, serverName: Schema.String }
})

export type Elicitation = typeof Elicitation.Type

const secretField = (request: ElicitationRequest): Option.Option<{ readonly key: string; readonly title: string | undefined }> => {
  const fields = Record.toEntries(Option.getOrElse(Option.map(decodeSecretSchema(request.requestedSchema), (schema) => schema.properties), () => ({})))
  const [only] = fields

  if (fields.length !== 1 || only === undefined) return Option.none()

  return Option.map(decodeWriteOnly(only[1]), (field) => ({ key: only[0], title: field.title }))
}

const signInOf = (request: ElicitationRequest): Option.Option<Elicitation> =>
  request.mode === "url" && request.url !== undefined
    ? Option.some(Elicitation.cases.SignIn.make({
      message: request.message,
      url: request.url,
      serverName: request.serverName,
      ...(request.elicitationId === undefined ? {} : { elicitationId: request.elicitationId })
    }))
    : Option.none()

const secretOf = (request: ElicitationRequest): Option.Option<Elicitation> =>
  Option.map(secretField(request), ({ key, title }) =>
    Elicitation.cases.Secret.make({ key, label: title ?? request.title ?? key, reason: request.message }))

const formOf = (request: ElicitationRequest): Elicitation =>
  Elicitation.cases.Form.make({
    ...(request.title === undefined ? {} : { title: request.title }),
    message: request.message,
    schema: request.requestedSchema ?? {},
    serverName: request.serverName
  })

const bodyOf = (elicitation: Elicitation): Requests.RequestBody =>
  Elicitation.match(elicitation, {
    Secret: ({ label, reason }) => SecretBody.make({ label, reason }),
    SignIn: ({ message, url, serverName }) => SignInBody.make({ message, url, serverName }),
    Form: ({ title, message, schema, serverName }) => FormBody.make({ ...(title === undefined ? {} : { title }), message, schema, serverName })
  })

export const ChatElicitations = {
  of: (request: ElicitationRequest): Elicitation =>
    Option.getOrElse(Option.orElse(signInOf(request), () => secretOf(request)), () => formOf(request)),

  idOf: (request: ElicitationRequest, fallback: string) => Ids.RequestId.make(`elicitation:${request.elicitationId ?? fallback}`),

  idOfCompletion: (elicitationId: string) => Ids.RequestId.make(`elicitation:${elicitationId}`),

  request: (opened: { readonly id: Ids.RequestId; readonly elicitation: Elicitation; readonly turnId: Ids.TurnId; readonly at: DateTime.Utc }): Requests.Request => ({
    id: opened.id,
    origin: TurnOrigin.make({ turnId: opened.turnId }),
    anchor: { messageId: null, toolCallId: null },
    openedAt: opened.at,
    channels: ["screen"],
    mayNotRespond: [],
    body: bodyOf(opened.elicitation)
  }),

  formDecision: (response: Requests.RequestResponse): ElicitationDecision =>
    Match.value(response).pipe(
      Match.tag("FormSubmitted", ({ values }) =>
        Option.match(decodeContent(values), {
          onNone: () => ElicitationDecision.cases.Cancel.make({}),
          onSome: (content) => ElicitationDecision.cases.Accept.make({ content: Record.map(content, (value) => typeof value === "object" ? Array.copy(value) : value) })
        })),
      Match.tag("Declined", () => ElicitationDecision.cases.Decline.make({})),
      Match.orElse(() => ElicitationDecision.cases.Cancel.make({}))
    )
}
