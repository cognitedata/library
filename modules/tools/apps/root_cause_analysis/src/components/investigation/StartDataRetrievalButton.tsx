import { IconArrowRight } from "@tabler/icons-react";

import { SplitCacheButton } from "@/components/investigation/SplitCacheButton";
import { useStartDataRetrievalViewModel } from "@/hooks/useStartDataRetrievalViewModel";

interface StartDataRetrievalButtonProps {
	className?: string;
}

export function StartDataRetrievalButton({
	className,
}: StartDataRetrievalButtonProps) {
	const {
		isCheckingStore,
		showCachedMenu,
		cacheAgeLabel,
		handleRunFresh,
		handleUseCached,
	} = useStartDataRetrievalViewModel();

	return (
		<SplitCacheButton
			isCheckingStore={isCheckingStore}
			showCachedMenu={showCachedMenu}
			freshLabel="Start data retrieval"
			cachedLabel="Continue to data retrieval"
			menuAriaLabel="Data retrieval options"
			rerunLabel="Run fresh data retrieval"
			cacheAgeLabel={cacheAgeLabel}
			trailingIcon={<IconArrowRight className="h-5 w-5" aria-hidden />}
			primaryButtonClassName="px-10 py-4 text-base font-semibold gap-3"
			dropdownTriggerClassName="py-4"
			className={className}
			onRunFresh={handleRunFresh}
			onUseCached={handleUseCached}
		/>
	);
}
