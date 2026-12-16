import { type ReactNode, useMemo } from "react";

import { AssetPropertyList } from "@/components/equipment/AssetPropertyList";
import { ISO14224Panels } from "@/components/equipment/ISO14224Panels";
import { InvestigationStartingPointBlock } from "@/components/investigation/InvestigationStartingPointBlock";
import { StartDataRetrievalButton } from "@/components/investigation/StartDataRetrievalButton";
import { EmptyStateWithAction } from "@/components/ui/EmptyStateWithAction";
import { ErrorAlert } from "@/components/ui/ErrorAlert";
import { LoadingRow } from "@/components/ui/LoadingRow";
import { StreamingActionBar } from "@/components/ui/StreamingText";
import { useInstanceDetails } from "@/hooks/useInstanceDetails";
import { useNavigation } from "@/hooks/useNavigation";
import { cn } from "@/lib/utils";
import { resolveIsoClassHint } from "@/utils/resolveIsoClassHint";

const EQUIPMENT_OVERVIEW_INSTRUCTION =
	"Take a look at the asset details — when you're ready, let's pull the operational data.";

export function EquipmentOverview() {
	const {
		activeFlow,
		startingPoint,
		selectedAsset,
		problemDescription,
		navigate,
	} = useNavigation();

	const assetRef = selectedAsset
		? { space: selectedAsset.space, externalId: selectedAsset.externalId }
		: null;

	const {
		data: resolvedAsset,
		isLoading,
		error,
		refetch,
		isFetching,
	} = useInstanceDetails(assetRef, "asset");

	const isoClassHint = useMemo(() => {
		if (!resolvedAsset)
			return selectedAsset?.description ?? selectedAsset?.name;
		return resolveIsoClassHint(resolvedAsset, selectedAsset);
	}, [resolvedAsset, selectedAsset]);

	if (activeFlow !== "investigation") {
		return (
			<EquipmentOverviewScrollShell className="max-w-3xl">
				<EmptyStateWithAction
					message="No active investigation. Start from the landing page to select an asset."
					actionLabel="Back to home"
					onAction={() => navigate("landing")}
				/>
			</EquipmentOverviewScrollShell>
		);
	}

	if (!selectedAsset) {
		return (
			<EquipmentOverviewScrollShell className="max-w-3xl">
				<EmptyStateWithAction
					message="No asset selected. Return to intake to choose an asset and describe the problem."
					actionLabel="Back to intake"
					onAction={() => navigate("incident")}
				/>
			</EquipmentOverviewScrollShell>
		);
	}

	const showDataRetrievalAction = !isLoading && !error && resolvedAsset != null;

	return (
		<EquipmentOverviewScrollShell className="max-w-6xl gap-4 p-6">
			<h1 className="sr-only">Equipment Overview</h1>
			{showDataRetrievalAction && (
				<StreamingActionBar
					text={EQUIPMENT_OVERVIEW_INSTRUCTION}
					className="shrink-0 flex-col items-start pb-5 sm:flex-row sm:items-center"
				>
					<StartDataRetrievalButton />
				</StreamingActionBar>
			)}

			<InvestigationStartingPointBlock
				asset={selectedAsset}
				problemDescription={problemDescription}
				notification={startingPoint?.notification}
			/>

			{isLoading && (
				<LoadingRow message="Loading asset details…" className="py-12" />
			)}

			{!isLoading && error && (
				<ErrorAlert
					title="Could not load asset details"
					message={error.message}
					onRetry={() => void refetch()}
					isRetrying={isFetching}
				/>
			)}

			{!isLoading && !error && resolvedAsset && (
				<div className="grid grid-cols-1 gap-5 lg:grid-cols-[2fr_5fr]">
					<div>
						<AssetPropertyList asset={resolvedAsset} />
					</div>
					<div>
						<ISO14224Panels isoClassHint={isoClassHint} />
					</div>
				</div>
			)}
		</EquipmentOverviewScrollShell>
	);
}

function EquipmentOverviewScrollShell({
	children,
	className,
}: {
	children: ReactNode;
	className?: string;
}) {
	return (
		<div
			className="flex min-h-0 flex-1 flex-col overflow-y-auto"
			data-testid="equipment-overview-scroll-region"
		>
			<div className={cn("mx-auto flex w-full flex-col", className)}>
				{children}
			</div>
		</div>
	);
}
