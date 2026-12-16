/**
 * Blueprint route shell — wraps canvas content with BlueprintProvider (Recoil + blueprint atoms).
 * Implementation lives in `@/Blueprint/pages/BlueprintPage`.
 */

import { RecentlyDeletedBlueprintGate } from "@/Blueprint/components/RecentlyDeletedBlueprint/RecentlyDeletedBlueprintGate";
import BlueprintPageContent from "@/Blueprint/pages/BlueprintPage";
import { BlueprintProvider } from "@/Blueprint/providers/BlueprintContextProvider";
import { useNavigation } from "@/contexts/NavigationContext";

/** Canvas state (BlueprintProvider + Recoil atoms) — providers live in App.tsx under ServiceProvider, AppConfigProvider, RecoilRoot. */
export function BlueprintRoute() {
  const { activeBlueprintId } = useNavigation();
  return (
    <BlueprintProvider>
      <RecentlyDeletedBlueprintGate blueprintId={activeBlueprintId}>
        <BlueprintPageContent />
      </RecentlyDeletedBlueprintGate>
    </BlueprintProvider>
  );
}
