import path from 'node:path';

import { fusionOpenPlugin, manifestCspPlugin } from '@cognite/app-sdk/vite';
import tailwindcss from '@tailwindcss/vite';
import react from '@vitejs/plugin-react';
import { defineConfig } from 'vite';
import mkcert from 'vite-plugin-mkcert';

export default defineConfig({
  base: './',
  // manifestCspPlugin() must stay first — its middleware sets the
  // Content-Security-Policy header before any HTML response is sent.
  plugins: [manifestCspPlugin(), react(), mkcert(), fusionOpenPlugin(), tailwindcss()],
  resolve: {
    dedupe: ['pdfjs-dist'],
    alias: {
      '@': path.resolve(__dirname, './src'),
      '@app.json': path.resolve(__dirname, './app.json'),
    },
  },
  optimizeDeps: {
    // Prevent Vite from pre-bundling a stale pdfjs API that mismatches the worker.
    exclude: ['pdfjs-dist'],
  },
  server: {
    port: 3001,
    watch: {
      ignored: [
        '**/*.md',
        '**/specs/**',
        '**/toolkit/**',
        '**/.cursor/**',
        '**/dist/**',
        '**/*.test.{ts,tsx}',
      ],
    },
  },
  worker: {
    format: 'es',
  },
});
