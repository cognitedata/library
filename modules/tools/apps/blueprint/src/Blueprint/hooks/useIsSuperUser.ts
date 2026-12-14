import { useAppRole } from "./useAppRole";

/**
 * Convenience hook — returns true when the current user has the Superuser role.
 * All super-user-gated UI in the timeseries / rule-library feature should import from here.
 */
export function useIsSuperUser(): boolean {
  const { canAdminister } = useAppRole();
  return canAdminister;
}
