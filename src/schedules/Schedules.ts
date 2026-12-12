import { Context, DateTime, Effect, Layer, PubSub, Schedule, Schema, Stream } from "effect"
import { AnswerPart } from "../answer/AnswerPart.ts"
import { Assistant } from "../assistant/Assistant.ts"
import { ConversationId, TurnId } from "../conversation/Conversation.ts"

export const MessageToShane = Schema.Struct({
  conversation: ConversationId,
  turn: TurnId,
  title: Schema.String,
  parts: Schema.Array(AnswerPart)
})

export type MessageToShane = typeof MessageToShane.Type

type Job = {
  readonly name: string
  readonly title: string
  readonly cron: string
  readonly timeZone: string
  readonly prompt: string
}

const morningBrief: Job = {
  name: "morning-brief",
  title: "Morning brief",
  cron: "30 7 * * *",
  timeZone: "America/Toronto",
  prompt: [
    "It is the morning brief. Summarise Shane's day for him: what is on his calendar today (say plainly if you have",
    "no calendar tool), how he slept and his health numbers from the health server, and any habit due today.",
    "Answer with one view through show_view: a short title, a keyValue of the day's numbers and events, and",
    "followUps with two or three things he might ask next. Keep any text to one sentence."
  ].join(" ")
}

export class Schedules extends Context.Service<Schedules, {
  readonly messages: Stream.Stream<MessageToShane>
}>()("sth-pocket/assistant/schedules/Schedules") {
  static readonly jobs: ReadonlyArray<Job> = [morningBrief]

  static readonly layer = Layer.effect(
    Schedules,
    Effect.gen(function*() {
      const assistant = yield* Assistant
      const outbox = yield* PubSub.unbounded<MessageToShane>()

      const runJob = Effect.fn("Schedules.runJob")(function*(job: Job) {
        const now = yield* DateTime.now
        const day = DateTime.formatIsoDate(DateTime.setZoneNamedUnsafe(now, job.timeZone))
        const conversation = ConversationId.make(job.name)
        const turn = TurnId.make(`${job.name}-${day}`)

        const parts = yield* Stream.runCollect(assistant.ask({ conversation, turn: { id: turn, text: job.prompt } }))

        yield* PubSub.publish(outbox, MessageToShane.make({ conversation, turn, title: job.title, parts }))
      })

      const schedule = (job: Job) =>
        Effect.schedule(runJob(job), Schedule.cron(job.cron, job.timeZone)).pipe(
          Effect.orDie,
          Effect.forkScoped
        )

      yield* Effect.forEach(Schedules.jobs, schedule, { discard: true })

      return Schedules.of({ messages: Stream.fromPubSub(outbox) })
    })
  )
}
