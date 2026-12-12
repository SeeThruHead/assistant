import { Conversation, Ids, MessagePart, Run } from "@chat-primitives/core/protocol"
import { assert, describe, it } from "@effect/vitest"
import { Array, DateTime, Option, Schema } from "effect"
import { type Translated, type TurnFrames, TurnTranslator } from "./TurnTranslator.ts"

const at = DateTime.makeUnsafe(0)

const isSettled = Schema.is(Conversation.MessageSettled)

const [Succeeded, , , Interrupted] = MessagePart.ToolStatus.members

const [, , , LimitReached] = Run.TurnOutcome.members

const toolCall = (uuid: string) => ({
  type: "assistant",
  parent_tool_use_id: null,
  uuid,
  message: {
    id: `msg_${uuid}`,
    content: [{ type: "text", text: "Looking." }, { type: "tool_use", id: "call-1", name: "Bash", input: { command: "ls" } }]
  }
})

const toolResult = {
  type: "user",
  parent_tool_use_id: null,
  message: { content: [{ type: "tool_result", tool_use_id: "call-1", content: "a.txt" }] }
}

const outOfSteps = { type: "result", subtype: "error_max_turns", is_error: true }

type Run = { readonly frames: TurnFrames; readonly outputs: ReadonlyArray<Translated> }

const run = (raws: ReadonlyArray<unknown>): Run =>
  Array.reduce(raws, { frames: TurnTranslator.start({ turnId: Ids.TurnId.make("turn-1"), chainEnd: null, steers: {} }), outputs: [] }, (ran: Run, raw) => {
    const [frames, translated] = TurnTranslator.step(ran.frames, raw, at)

    return { frames, outputs: Array.append(ran.outputs, translated) }
  })

const settledMessages = (outputs: ReadonlyArray<Translated>) =>
  Array.map(Array.filter(Array.flatMap(outputs, (output) => output.bodies), isSettled), (body) => body.message)

describe("TurnTranslator", () => {
  it("holds a reply that calls a tool until the tool's result arrives, then settles it with the outcome", () => {
    const { frames, outputs } = run([toolCall("entry-1"), toolResult])
    const [settled] = settledMessages(outputs)

    assert.deepStrictEqual(settledMessages(Array.take(outputs, 1)), [])
    assert.deepStrictEqual(settled?.parts[1], {
      type: "tool",
      toolCallId: Ids.ToolCallId.make("call-1"),
      tool: { name: "Bash", presentation: "shell" },
      params: { command: "ls" },
      status: Succeeded.make({ result: "a.txt" })
    })
    assert.deepStrictEqual(frames.settled, [Ids.MessageId.make("entry-1")])
  })

  it("settles a reply still waiting on a tool as aborted when the turn ends, and maps the step limit", () => {
    const { outputs } = run([toolCall("entry-1"), outOfSteps])
    const [settled] = settledMessages(outputs)
    const ended = Array.findFirst(outputs, (output) => Option.isSome(output.ended)).pipe(Option.flatMap((output) => output.ended))

    assert.isTrue(settled?.aborted)
    assert.deepStrictEqual(settled?.parts[1], {
      type: "tool",
      toolCallId: Ids.ToolCallId.make("call-1"),
      tool: { name: "Bash", presentation: "shell" },
      params: { command: "ls" },
      status: Interrupted.make({})
    })
    assert.deepStrictEqual(Option.map(ended, (end) => end.outcome), Option.some(LimitReached.make({ limit: "modelSteps" })))
  })

  it("retracts a reply settled this turn when a later reply supersedes it, chains after its parent, and reports older ids", () => {
    const reply = (uuid: string, supersedes?: ReadonlyArray<string>) => ({
      type: "assistant",
      parent_tool_use_id: null,
      uuid,
      ...(supersedes === undefined ? {} : { supersedes }),
      message: { id: `msg_${uuid}`, content: [{ type: "text", text: uuid }] }
    })
    const { frames, outputs } = run([reply("entry-1"), reply("entry-2", ["entry-1", "entry-0"])])
    const retracted = Array.filter(Array.flatMap(outputs, (output) => output.bodies), Schema.is(Conversation.MessagesRetracted))
    const [, second] = settledMessages(outputs)

    assert.deepStrictEqual(retracted, [Conversation.MessagesRetracted.make({ messageIds: [Ids.MessageId.make("entry-1")], reason: "superseded" })])
    assert.strictEqual(second?.parentId, null)
    assert.deepStrictEqual(frames.settled, [Ids.MessageId.make("entry-2")])
    assert.deepStrictEqual(outputs[1]?.supersededOutsideTurn, [Ids.MessageId.make("entry-0")])
  })

  it("reports a completed elicitation", () => {
    const { outputs } = run([{ type: "system", subtype: "elicitation_complete", mcp_server_name: "github", elicitation_id: "elicit-1" }])

    assert.deepStrictEqual(outputs[0]?.completedElicitations, ["elicit-1"])
  })
})
