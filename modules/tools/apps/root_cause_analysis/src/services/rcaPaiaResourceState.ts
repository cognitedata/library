export interface RcaPaiaResourceContext {
  sessionKey: string;
  rcaText: string;
}

let currentContext: RcaPaiaResourceContext | null = null;

export function setRcaPaiaResourceContext(context: RcaPaiaResourceContext): void {
  const sessionKey = context.sessionKey.trim();
  const rcaText = context.rcaText.trim();

  if (!sessionKey || !rcaText) {
    throw new Error('Investigation session and RCA report text are required for PAIA resources.');
  }

  currentContext = { sessionKey, rcaText };
}

export function clearRcaPaiaResourceContext(): void {
  currentContext = null;
}

export function getRcaPaiaResourceContext(): RcaPaiaResourceContext | null {
  return currentContext;
}

/** Test helper */
export function resetRcaPaiaResourceContextForTests(): void {
  currentContext = null;
}
