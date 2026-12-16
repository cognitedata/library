import { useServiceContext } from "@/Blueprint/providers/ServiceProvider";
import { useQuery } from "@tanstack/react-query";
import { type ReactNode, createContext, useContext } from "react";

const EMPTY_MAP = new Map<string, string>();

const ProfilesContext = createContext<Map<string, string>>(EMPTY_MAP);

/**
 * Loads CDF user profiles once after auth and exposes email → displayName for mention rendering.
 * Gracefully degrades to an empty map if profiles:list is unavailable.
 */
export function ProfilesProvider({ children }: { children: ReactNode }) {
  const { client } = useServiceContext();

  const query = useQuery({
    queryKey: ["profiles-directory"],
    enabled: Boolean(client),
    staleTime: 5 * 60_000,
    queryFn: async () => {
      try {
        const items = await client!.profiles
          .list({ limit: 1000 })
          .autoPagingToArray({ limit: Number.POSITIVE_INFINITY });
        const map = new Map<string, string>();
        for (const p of items) {
          if (p.email) {
            map.set(p.email.toLowerCase(), p.displayName?.trim() || p.email);
          }
        }
        return map;
      } catch {
        return EMPTY_MAP;
      }
    },
  });

  return (
    <ProfilesContext.Provider value={query.data ?? EMPTY_MAP}>{children}</ProfilesContext.Provider>
  );
}

export function useProfilesMap(): Map<string, string> {
  return useContext(ProfilesContext);
}

/** Author / header label: CDF display name when present in `profileMap`, else raw email. */
export function resolveProfileDisplayName(
  email: string | undefined | null,
  profileMap?: Map<string, string>
): string {
  const raw = email?.trim();
  if (!raw) return "";
  const mapped = profileMap?.get(raw.toLowerCase());
  return mapped?.trim() ? mapped.trim() : raw;
}
