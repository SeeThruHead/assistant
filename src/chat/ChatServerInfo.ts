import type { ServerInfo } from "@chat-primitives/core/protocol"

export const ChatServerInfo: ServerInfo.ServerInfo = {
  protocol: "chat-primitives/2",
  capabilities: {
    ghostThreads: true,
    ghostBranching: "full",
    search: false,
    importArchive: false,
    preflight: false,
    grants: true,
    cryptoShred: false,
    approvalAuthority: false
  },
  defaults: {
    stopCascade: "none",
    redaction: "off",
    privacyFloor: "any",
    voiceChannelKinds: []
  },
  limits: { maxUploadBytes: 0, chunkSize: 0 }
}
