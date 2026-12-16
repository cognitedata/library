import { getAppConfig } from "@/app-config";
import type { Page } from "@/contexts/NavigationContext";

export type FusionNavigationState = {
  page: Page;
  blueprintId: string | null;
};

export type FusionShareUrlConfig = {
  subdomain: string;
  project: string;
  cluster: string;
  workspace?: string;
};

export const FUSION_INTERNAL_STATE_PARAM = "customAppInternalState";

export function extractClusterFromBaseUrl(baseUrl: string): string {
  try {
    const url = new URL(baseUrl);
    return url.hostname;
  } catch {
    return baseUrl.replace(/^https?:\/\//, "").replace(/\/$/, "");
  }
}

/** Parse org, project, cluster, and workspace from a Fusion browser URL. */
export function parseFusionHostFromUrl(urlString: string): Partial<FusionShareUrlConfig> | null {
  try {
    const url = new URL(urlString);
    const hostSuffix = getAppConfig().fusion.hostSuffix;
    if (!url.hostname.endsWith(hostSuffix)) return null;

    const prefix = url.hostname.slice(0, -hostSuffix.length);
    const subdomain = prefix && !prefix.includes(".") ? prefix : undefined;
    const project = url.pathname.match(/^\/([^/]+)/)?.[1];
    const workspace = url.searchParams.get("workspace")?.trim() || undefined;
    const cluster = url.searchParams.get("cluster")?.trim() || undefined;

    return {
      ...(subdomain ? { subdomain } : {}),
      ...(project ? { project } : {}),
      ...(workspace ? { workspace } : {}),
      ...(cluster ? { cluster } : {}),
    };
  } catch {
    return null;
  }
}

export async function resolveFusionShareUrlConfig(
  api: {
    getProject: () => Promise<string>;
    getBaseUrl: () => Promise<string>;
  },
  referrer = typeof document !== "undefined" ? document.referrer : ""
): Promise<FusionShareUrlConfig | null> {
  const [project, baseUrl] = await Promise.all([api.getProject(), api.getBaseUrl()]);
  const referrerHost = referrer ? parseFusionHostFromUrl(referrer) : null;
  const cluster = extractClusterFromBaseUrl(baseUrl) || referrerHost?.cluster || undefined;
  const subdomain = referrerHost?.subdomain;
  const resolvedProject = project || referrerHost?.project;

  if (!subdomain || !resolvedProject || !cluster) {
    return null;
  }

  return {
    subdomain,
    project: resolvedProject,
    cluster,
    workspace: referrerHost?.workspace,
  };
}

export function serializeFusionNavigationState(page: Page, blueprintId: string | null): string {
  return JSON.stringify({
    page,
    blueprintId: page === "blueprint" ? blueprintId : null,
  });
}

export function parseFusionNavigationState(
  raw: string | null | undefined
): FusionNavigationState | null {
  if (!raw?.trim()) return null;
  try {
    const parsed = JSON.parse(raw) as { page?: Page; blueprintId?: string | null };
    if (parsed.blueprintId?.trim()) {
      return { page: "blueprint", blueprintId: parsed.blueprintId.trim() };
    }
    if (parsed.page && parsed.page !== "home" && parsed.page !== "blueprint") {
      return { page: parsed.page, blueprintId: null };
    }
  } catch {
    // Malformed persisted state — ignore and fall back to defaults.
  }
  return null;
}
