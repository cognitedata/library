import { mergeConfig } from 'vite';
import { defineConfig } from 'vitest/config';

import viteConfig from './vite.config.ts';

export default mergeConfig(
  viteConfig,
  defineConfig({
    test: {
      globals: true,
      environment: 'happy-dom',
      setupFiles: ['./vitest.setup.ts'],
      include: ['src/**/*.test.{ts,tsx}'],
      // Aura reads `import.meta.env.VITEST`. Vitest leaves node_modules
      // untransformed, so that object is missing unless Aura is inlined.
      server: {
        deps: {
          inline: ['@cognite/aura'],
        },
      },
      exclude: ['**/node_modules/**', '**/.agents/**', '**/.claude/**'],
      // Limit concurrent workers to reduce peak memory usage.
      maxWorkers: 4,
      coverage: {
        provider: 'v8',
        reporter: ['text', 'text-summary', 'lcov'],
        include: ['src/**/*.{ts,tsx}'],
        exclude: [
          '**/*.d.ts',
          'src/**/*.test.{ts,tsx}',
          'src/**/*.spec.{ts,tsx}',
          'src/**/vite-env.d.ts',
          'src/main.tsx',
        ],
        thresholds: {
          lines: 80,
          branches: 80,
        },
      },
    },
  }),
);
