import {
  type FusionShareUrlConfig,
  parseFusionNavigationState,
  resolveFusionShareUrlConfig,
  serializeFusionNavigationState,
} from "@/contexts/fusionHostNavigation";
import { parseNavigationFromSearch, syncNavigationUrl } from "@/contexts/navigationUrl";
import { generateBlueprintShareUrl } from "@/utils/fusionUrl";
import { type HostAppAPI, connectToHostApp } from "@cognite/app-sdk";
import {
  type ReactNode,
  createContext,
  useCallback,
  useContext,
  useEffect,
  useMemo,
  useRef,
  useState,
} from "react";

export type Page = "home" | "blueprint" | "settings" | "ruleLibrary" | "reports";

export type NavigateOptions = {
  blueprintId?: string | null;
  /** Use replaceState instead of pushState (e.g. when minting a new blueprint id). */
  replace?: boolean;
};

export type NavigationGuard = (target: Page, options?: NavigateOptions) => Promise<boolean>;

interface NavigationContextType {
  currentPage: Page;
  activeBlueprintId: string | null;
  navigate: (page: Page, options?: NavigateOptions) => void;
  setNavigationGuard: (guard: NavigationGuard | null) => void;
  buildBlueprintShareUrl: (blueprintId: string) => string;
  /** Fusion host API when embedded; null in standalone dev or before connect resolves. */
  hostAppApi: HostAppAPI | null;
}

const NavigationContext = createContext<NavigationContextType | undefined>(undefined);

function getInitialNavigationState(): { page: Page; blueprintId: string | null } {
  if (typeof window === "undefined") {
    return { page: "home", blueprintId: null };
  }
  const parsed = parseNavigationFromSearch(window.location.search);
  return { page: parsed.page, blueprintId: parsed.blueprintId };
}

export function NavigationProvider({ children }: { children: ReactNode }) {
  const initial = getInitialNavigationState();
  const [currentPage, setCurrentPage] = useState<Page>(initial.page);
  const [activeBlueprintId, setActiveBlueprintId] = useState<string | null>(initial.blueprintId);
  const guardRef = useRef<NavigationGuard | null>(null);
  const hostApiRef = useRef<HostAppAPI | null>(null);
  const [hostAppApi, setHostAppApi] = useState<HostAppAPI | null>(null);
  const [fusionShareConfig, setFusionShareConfig] = useState<FusionShareUrlConfig | null>(null);

  const buildBlueprintShareUrl = useCallback(
    (blueprintId: string) => {
      if (!fusionShareConfig || !blueprintId) return "";
      return generateBlueprintShareUrl(blueprintId, fusionShareConfig);
    },
    [fusionShareConfig]
  );

  const syncFusionHostState = useCallback((page: Page, blueprintId: string | null) => {
    const api = hostApiRef.current;
    if (!api) return;
    void api.syncInternalState(serializeFusionNavigationState(page, blueprintId));
  }, []);

  const applyNavigation = useCallback(
    (page: Page, blueprintId: string | null, options?: NavigateOptions) => {
      setCurrentPage(page);
      setActiveBlueprintId(page === "blueprint" ? blueprintId : null);
      syncNavigationUrl(page, page === "blueprint" ? blueprintId : null, {
        replace: options?.replace,
      });
      syncFusionHostState(page, blueprintId);
    },
    [syncFusionHostState]
  );

  const setNavigationGuard = useCallback((guard: NavigationGuard | null) => {
    guardRef.current = guard;
  }, []);

  const navigate = useCallback(
    (page: Page, options?: NavigateOptions) => {
      const blueprintId = page === "blueprint" ? (options?.blueprintId ?? activeBlueprintId) : null;

      const commit = () => applyNavigation(page, blueprintId, options);

      if (guardRef.current) {
        guardRef.current(page, options).then((proceed) => {
          if (proceed) commit();
        });
      } else {
        commit();
      }
    },
    [activeBlueprintId, applyNavigation]
  );

  useEffect(() => {
    let cancelled = false;

    connectToHostApp()
      .then(async ({ api, initialState }) => {
        if (cancelled) return;
        hostApiRef.current = api;
        // The API is a callable comlink proxy: passed directly, React would call it as an updater.
        setHostAppApi(() => api);
        const shareConfig = await resolveFusionShareUrlConfig(api);
        if (!cancelled && shareConfig) {
          setFusionShareConfig(shareConfig);
        }
        const restored = parseFusionNavigationState(initialState);
        if (restored) {
          applyNavigation(restored.page, restored.blueprintId, { replace: true });
        }
      })
      .catch(() => {
        // Standalone dev (not embedded in Fusion) — local URL params only.
      });

    return () => {
      cancelled = true;
      hostApiRef.current = null;
      setHostAppApi(null);
    };
  }, [applyNavigation]);

  useEffect(() => {
    const onPopState = () => {
      const parsed = parseNavigationFromSearch(window.location.search);
      setCurrentPage(parsed.page);
      setActiveBlueprintId(parsed.blueprintId);
    };

    window.addEventListener("popstate", onPopState);
    return () => window.removeEventListener("popstate", onPopState);
  }, []);

  const ctxValue = useMemo(
    () => ({
      currentPage,
      activeBlueprintId,
      navigate,
      setNavigationGuard,
      buildBlueprintShareUrl,
      hostAppApi,
    }),
    [
      currentPage,
      activeBlueprintId,
      navigate,
      setNavigationGuard,
      buildBlueprintShareUrl,
      hostAppApi,
    ]
  );

  return <NavigationContext.Provider value={ctxValue}>{children}</NavigationContext.Provider>;
}

// eslint-disable-next-line react-refresh/only-export-components
export function useNavigation() {
  const context = useContext(NavigationContext);
  if (context === undefined) {
    throw new Error("useNavigation must be used within a NavigationProvider");
  }
  return context;
}

/** Like `useNavigation` but undefined outside a provider (components that also render in tests). */
export function useOptionalNavigation() {
  return useContext(NavigationContext);
}

/** Fusion host API from the single connectToHostApp session in NavigationProvider. */
export function useHostAppApi(): HostAppAPI | null {
  return useNavigation().hostAppApi;
}
