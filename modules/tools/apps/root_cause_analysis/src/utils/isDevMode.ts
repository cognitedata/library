/** True when the app is running via Vite dev server (`npm run dev`). */
export function isDevMode(): boolean {
  return import.meta.env.DEV;
}
