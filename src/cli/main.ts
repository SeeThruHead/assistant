import { BunRuntime } from "@effect/platform-bun"
import { Effect, Layer, Stream, Terminal } from "effect"
import { Argument, Command, Flag } from "effect/cli"
import { SecureRandom } from "effect/crypto"
import { AnswerPart } from "../answer/AnswerPart.ts"
import { Assistant } from "../assistant/Assistant.ts"
import { AssistantLive } from "../AssistantLive.ts"
import { ConversationId, TurnId } from "../conversation/Conversation.ts"

const printed = (part: AnswerPart) =>
  AnswerPart.match(part, {
    TextDelta: ({ text }) => text,
    ToolCallStarted: ({ name, summary }) => `\n[tool ▸ ${name}] ${summary}\n`,
    ToolCallFinished: ({ name, status }) => `[tool ${status === "ok" ? "✓" : "✗"} ${name}]\n`,
    ViewShown: ({ view }) => `\n[view] ${JSON.stringify(view)}\n`,
    Failed: ({ message }) => `\n[failed] ${message}\n`
  })

const ask = Command.make(
  "ask",
  {
    question: Argument.String("question").pipe(Argument.withDescription("What to ask the assistant")),
    conversation: Flag.String("conversation").pipe(
      Flag.withDescription("Which conversation the turn belongs to"),
      Flag.withDefault("cli")
    )
  },
  Effect.fn(function*({ question, conversation }) {
    const assistant = yield* Assistant
    const terminal = yield* Terminal.Terminal
    const random = yield* SecureRandom.SecureRandom
    const turnId = yield* random.uuidV4()

    yield* assistant.ask({
      conversation: ConversationId.make(conversation),
      turn: { id: TurnId.make(turnId), text: question }
    }).pipe(Stream.runForEach((part) => terminal.display(printed(part))))

    yield* terminal.display("\n")
  })
).pipe(Command.withDescription("Ask the assistant one question and print its answer parts as they arrive"))

Command.run(ask, { version: "0.1.0" }).pipe(
  Effect.provide(Layer.mergeAll(AssistantLive, SecureRandom.layerWebCrypto)),
  BunRuntime.runMain
)
