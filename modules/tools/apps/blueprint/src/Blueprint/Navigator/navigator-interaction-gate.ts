/** Pause heavy relation-prefetch DMS batches while the user interacts with the navigator sidebar. */
const NAVIGATOR_INTERACTION_PAUSE_MS = 15_000;

let navigatorInteractionPausedUntil = 0;

export function extendNavigatorInteractionPause(): void {
  navigatorInteractionPausedUntil = Date.now() + NAVIGATOR_INTERACTION_PAUSE_MS;
}

export function isNavigatorInteractionPaused(): boolean {
  return Date.now() < navigatorInteractionPausedUntil;
}

export async function waitWhileNavigatorInteractionPaused(): Promise<void> {
  while (isNavigatorInteractionPaused()) {
    await new Promise<void>((resolve) => {
      window.setTimeout(resolve, 50);
    });
  }
}
