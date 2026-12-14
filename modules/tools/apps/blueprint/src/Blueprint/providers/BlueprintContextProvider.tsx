import type { FC, MutableRefObject, PropsWithChildren } from "react";
import { createContext, useCallback, useContext, useMemo, useRef } from "react";
import type { CogniteOrnate } from "../../ornate";

export type BlueprintContextValue = {
  ornateViewer?: MutableRefObject<CogniteOrnate | undefined>;
  setOrnateViewer: (nextOrnateViewer?: CogniteOrnate) => void;
};

export const blueprintContextDefaultValue: BlueprintContextValue = {
  setOrnateViewer: () => null,
};

export const BlueprintContext = createContext<BlueprintContextValue>(blueprintContextDefaultValue);

export const BlueprintProvider: FC<PropsWithChildren> = ({ children }) => {
  const ornateViewer = useRef<CogniteOrnate | undefined>(undefined);
  const setOrnateViewer = useCallback((nextOrnateViewer?: CogniteOrnate) => {
    ornateViewer.current = nextOrnateViewer;
  }, []);

  const value = useMemo(() => {
    return {
      ornateViewer,
      setOrnateViewer,
    };
  }, [setOrnateViewer]);

  return <BlueprintContext.Provider value={value}>{children}</BlueprintContext.Provider>;
};

export const useBlueprintContext = () => {
  const context = useContext(BlueprintContext);
  if (context) {
    // we never even render context if it is not for already authenticated user, so we do manual type narrowing here
    return context;
  }
  throw new Error("useBlueprintContext must be used within an ServiceProvider");
};
