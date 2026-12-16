import type { Page } from "@/contexts/NavigationContext";

export const BLUEPRINT_ID_QUERY_PARAM = "blueprintId";
export const PAGE_QUERY_PARAM = "page";

const NON_HOME_PAGES: Page[] = ["settings", "ruleLibrary", "reports"];

export function isNonHomePage(value: string | null): value is Exclude<Page, "home" | "blueprint"> {
  return value != null && (NON_HOME_PAGES as string[]).includes(value);
}

export type ParsedNavigationUrl = {
  page: Page;
  blueprintId: string | null;
};

export function parseNavigationFromSearch(search: string): ParsedNavigationUrl {
  const params = new URLSearchParams(search.startsWith("?") ? search.slice(1) : search);
  const blueprintId = params.get(BLUEPRINT_ID_QUERY_PARAM)?.trim() || null;
  if (blueprintId) {
    return { page: "blueprint", blueprintId };
  }

  const pageParam = params.get(PAGE_QUERY_PARAM);
  if (isNonHomePage(pageParam)) {
    return { page: pageParam, blueprintId: null };
  }

  return { page: "home", blueprintId: null };
}

export function buildNavigationSearch(
  currentSearch: string,
  page: Page,
  blueprintId: string | null
): string {
  const params = new URLSearchParams(
    currentSearch.startsWith("?") ? currentSearch.slice(1) : currentSearch
  );
  params.delete(BLUEPRINT_ID_QUERY_PARAM);
  params.delete(PAGE_QUERY_PARAM);

  if (page === "blueprint" && blueprintId) {
    params.set(BLUEPRINT_ID_QUERY_PARAM, blueprintId);
  } else if (page !== "home") {
    params.set(PAGE_QUERY_PARAM, page);
  }

  const query = params.toString();
  return query ? `?${query}` : "";
}

export function syncNavigationUrl(
  page: Page,
  blueprintId: string | null,
  options?: { replace?: boolean }
): void {
  if (typeof window === "undefined") return;

  const nextSearch = buildNavigationSearch(window.location.search, page, blueprintId);
  const nextUrl = `${window.location.pathname}${nextSearch}${window.location.hash}`;
  const currentUrl = `${window.location.pathname}${window.location.search}${window.location.hash}`;

  if (nextUrl === currentUrl) return;

  if (options?.replace) {
    window.history.replaceState(null, "", nextUrl);
  } else {
    window.history.pushState(null, "", nextUrl);
  }
}
