/** Matches `scheme:` at the start, but not `host:port` (e.g. `localhost:3000`, `example.com:8080/x`). */
const SCHEME_PREFIX = /^[a-z][a-z0-9+.-]*:/i;
const HOST_PORT_PREFIX = /^[^/?#:@\s]+:\d+(?:[/?#]|$)/;

/**
 * Turns whatever the user typed into an absolute http(s) URL, or `null` when it isn't one.
 *
 * - trims the input;
 * - adds `https://` when there is no scheme (`google.com` → `https://google.com`);
 * - only accepts http and https URLs that have a host (no `javascript:`, `mailto:`, `data:` …).
 */
export function normalizeLinkUrl(input: string | null | undefined): string | null {
  const trimmed = (input ?? "").trim();
  if (trimmed === "") return null;

  const hasScheme = SCHEME_PREFIX.test(trimmed) && !HOST_PORT_PREFIX.test(trimmed);
  let candidate = hasScheme ? trimmed : `https://${trimmed.replace(/^\/\//, "")}`;
  // "https:google.com" / "https:/google.com" are not what the user meant; let `new URL` decide.
  if (hasScheme && /^https?:(?!\/\/)/i.test(candidate)) {
    candidate = candidate.replace(/^(https?):\/*/i, "$1://");
  }

  let parsed: URL;
  try {
    parsed = new URL(candidate);
  } catch {
    return null;
  }
  if (parsed.protocol !== "http:" && parsed.protocol !== "https:") return null;
  if (parsed.hostname === "") return null;
  // Chrome accepts spaces in a host and percent-encodes them ("not a url" → "not%20a%20url").
  const authority = candidate.replace(/^https?:\/\//i, "").split(/[/?#]/)[0];
  if (/[\s%]/.test(authority)) return null;
  return candidate;
}

/** Host of a normalized URL, used as the default link name. */
export function hostOfLinkUrl(normalizedUrl: string): string {
  try {
    return new URL(normalizedUrl).hostname;
  } catch {
    return normalizedUrl;
  }
}
