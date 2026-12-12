import { Layer } from "effect"
import { PendingSteers } from "../chat/PendingSteers.ts"
import { ThreadWriter } from "../chat/ThreadWriter.ts"
import { GhostHomes } from "../session/GhostHomes.ts"
import { MessageAnchors } from "../thread/MessageAnchors.ts"
import { ThreadEventLog } from "../thread/ThreadEventLog.ts"
import { ThreadStorage } from "../thread/ThreadStorage.ts"
import { ToolDefinitions } from "../tools/ToolDefinitions.ts"
import { ToolGrants } from "../tools/ToolGrants.ts"
import { ChatFiles } from "./ChatFiles.ts"
import { FileAccess } from "./FileAccess.ts"
import { ThreadLists } from "./ThreadLists.ts"

export const ChatLive = Layer.mergeAll(ThreadLists.layer, ChatFiles.layer, FileAccess.layer).pipe(
  Layer.provideMerge(ThreadWriter.layer),
  Layer.provideMerge(Layer.mergeAll(ThreadEventLog.layer, MessageAnchors.layer, ToolGrants.layer, PendingSteers.layer, ToolDefinitions.layer, GhostHomes.layer)),
  Layer.provideMerge(ThreadStorage.layer)
)
