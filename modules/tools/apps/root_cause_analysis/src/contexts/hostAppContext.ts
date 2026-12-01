import type { HostAppAPI } from "@cognite/app-sdk";
import { createContext } from "react";

export const HostAppContext = createContext<HostAppAPI | null>(null);
