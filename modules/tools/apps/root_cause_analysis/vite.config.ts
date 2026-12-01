import path from 'node:path';

import { fusionOpenPlugin, manifestCspPlugin, mkcertPlugin } from '@cognite/app-sdk/vite';
import tailwindcss from '@tailwindcss/vite';
import react from '@vitejs/plugin-react';
import { defineConfig } from 'vite';

export default defineConfig({
  base: './',
  plugins: [
    // The SDK reporter is an inline <script>. Fusion production CSP is
    // script-src 'self', which blocks it. Dev server only.
    { ...manifestCspPlugin(), apply: 'serve' },
    react(),
    mkcertPlugin(),
    fusionOpenPlugin(),
    tailwindcss(),
  ],
  resolve: {
    dedupe: ['pdfjs-dist'],
    alias: {
      '@': path.resolve(import.meta.dirname, './src'),
      '@app.json': path.resolve(import.meta.dirname, './app.json'),
    },
  },
  optimizeDeps: {
    // Prevent Vite from pre-bundling a stale pdfjs API that mismatches the worker.
    exclude: ['pdfjs-dist'],
  },
  server: {
    port: 3001,
    headers: {
      'Permissions-Policy': 'clipboard-write=*',
    },
    watch: {
      ignored: [
        '**/*.md',
        '**/specs/**',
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
