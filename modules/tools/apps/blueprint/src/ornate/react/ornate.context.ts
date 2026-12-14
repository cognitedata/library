import { createContext } from "react";

import type { CogniteOrnate } from "../ornate";

export type OrnateContextProps = {
  ornateInstance: CogniteOrnate | null;
};

export const OrnateContext = createContext<OrnateContextProps>({
  ornateInstance: null,
});
