import { atom } from "recoil";

import type { ActiveSidebarTab } from "./types";

export const activeSidebarTabAtom = atom<ActiveSidebarTab>({
  key: "activeSidebarTab",
  default: "Rules",
});

/** Asks the sidebar to open its Updates tab, scrolled to a sheet when `sheetId` is set. */
export type UpdatesTabRequest = { sheetId?: string; nonce: number };

export const updatesTabRequestAtom = atom<UpdatesTabRequest | undefined>({
  key: "updatesTabRequest",
  default: undefined,
});
