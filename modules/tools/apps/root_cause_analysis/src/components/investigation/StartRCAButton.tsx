import { SplitCacheButton } from "@/components/investigation/SplitCacheButton";
import { useInvestigationSessionKey } from "@/hooks/useInvestigationSessionKey";
import { useNavigation } from "@/hooks/useNavigation";
import { useStoredSessionLookup } from "@/hooks/useStoredSessionLookup";
import { formatInvestigationCacheAge } from "@/utils/investigationCacheTime";

interface StartRCAButtonProps {
	className?: string;
}

export function StartRCAButton({ className }: StartRCAButtonProps) {
	const { activeFlow, beginRcaAnalysis, fetchStoredSession, rcaCache } =
		useNavigation();
	const sessionKey = useInvestigationSessionKey();
	const memoryCachedRca = sessionKey ? rcaCache[sessionKey] : undefined;

	const { data: storedRcaCompletedAt, isChecking: isCheckingStore } =
		useStoredSessionLookup({
			activeFlow,
			sessionKey,
			fetchStoredSession,
			select: (session) => session?.rca?.completedAt ?? null,
			hasMemoryCache: memoryCachedRca != null,
		});

	const hasCachedRca = memoryCachedRca != null || storedRcaCompletedAt != null;

	const showCachedMenu =
		activeFlow === "investigation" && !isCheckingStore && hasCachedRca;

	const cacheAgeIso =
		storedRcaCompletedAt ?? (memoryCachedRca ? new Date().toISOString() : null);
	const cacheAgeLabel = cacheAgeIso
		? formatInvestigationCacheAge(cacheAgeIso)
		: null;

	return (
		<SplitCacheButton
			isCheckingStore={isCheckingStore}
			showCachedMenu={showCachedMenu}
			freshLabel="Continue to RCA analysis →"
			cachedLabel="Continue to RCA analysis →"
			menuAriaLabel="RCA analysis options"
			rerunLabel="Re-run RCA analysis"
			cacheAgeLabel={cacheAgeLabel}
			className={className}
			onRunFresh={() => beginRcaAnalysis("run-fresh")}
			onUseCached={() => beginRcaAnalysis("use-cached")}
		/>
	);
}
