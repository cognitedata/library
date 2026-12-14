import { atom } from "recoil";

export const navigatorSearchStringAtom = atom<string>({
  key: "navigatorSearchString",
  default: "",
});
