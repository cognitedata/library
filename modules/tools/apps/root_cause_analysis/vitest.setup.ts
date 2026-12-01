import '@testing-library/jest-dom/vitest';
import type { ReactNode } from 'react';
import { vi } from 'vitest';

if (typeof window !== 'undefined' && typeof window.print !== 'function') {
  window.print = vi.fn();
}

// Global stub for Fusion host SDK — override per test with vi.mocked(useCogniteSdk).
vi.mock('@cognite/app-sdk/react', () => ({
  CogniteSdkProvider: ({ children }: { children: ReactNode }) => children,
  useCogniteSdk: vi.fn(() => ({ project: 'test-project' })),
}));
