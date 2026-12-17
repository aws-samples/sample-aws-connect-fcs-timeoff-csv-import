import { defineConfig } from 'vitest/config';

export default defineConfig({
  test: {
    include: ['test/**/*.test.ts'],
    environment: 'node',
    // Every test runs against fakes or mocked AWS clients; nothing reaches the network.
    restoreMocks: true,
    coverage: { include: ['src/**/*.ts'], reporter: ['text', 'html'] },
  },
});
