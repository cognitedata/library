/// <reference types="vite/client" />

interface ImportMetaEnv {
  readonly PROJECT: string;
  readonly BASE_URL: string;
  readonly CLIENT_ID: string;
  readonly CLIENT_SECRET: string;
  readonly DEV_MODE?: string;
}

interface ImportMeta {
  readonly env: ImportMetaEnv;
}

interface Window {
  /**
   * Set by the inline boot watchdog in index.html; flipped to true once React mounts
   * (see src/main.tsx). Read by the watchdog to stop treating errors/timeouts as boot
   * failures once the app is up.
   */
  __APP_BOOTED__?: boolean;
  /** Called from src/main.tsx right after createRoot().render() mounts. */
  __markAppBooted?: () => void;
}
