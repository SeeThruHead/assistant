import { Context, type Effect } from "effect"
import type { RpcClient, RpcGroup } from "effect/rpc"
import type { MessageId } from "../Ids.ts"
import type { RequestBody } from "../Requests.ts"
import { ServerQueries, ThreadCommands, ThreadQueries } from "../Rpcs.ts"
import type { ThreadId } from "../ThreadId.ts"

export const ContractRpcs = ThreadCommands.merge(ThreadQueries, ServerQueries)

export type ContractClient = RpcClient.RpcClient<RpcGroup.Rpcs<typeof ContractRpcs>>

export type ScriptedAgent = {
  readonly streamPreview: (threadId: ThreadId, text: string) => Effect.Effect<void>
  readonly finishTurn: (threadId: ThreadId) => Effect.Effect<void>
  readonly openRequest: (threadId: ThreadId, body: RequestBody) => Effect.Effect<void>
  readonly supersede: (threadId: ThreadId, messageIds: ReadonlyArray<MessageId>) => Effect.Effect<void>
}

export class ContractHarness extends Context.Service<
  ContractHarness,
  {
    readonly client: ContractClient
    readonly agent: ScriptedAgent
    readonly restart: Effect.Effect<void>
  }
>()("chat-primitives/protocol/testing/ContractHarness") {}
