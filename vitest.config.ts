import { defineConfig } from "vitest/config"

export default defineConfig({
  ssr: {
    resolve: {
      conditions: ["bun"]
    }
  },
  test: {
    include: ["src/**/*.test.ts"]
  }
})
