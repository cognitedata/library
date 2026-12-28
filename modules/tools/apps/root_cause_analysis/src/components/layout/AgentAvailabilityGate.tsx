import type { ReactNode } from "react";

import { AgentAvailabilityAlert } from "@/components/layout/AgentAvailabilityAlert";
import { LoadingRow } from "@/components/ui/LoadingRow";
import { useAgentAvailability } from "@/hooks/useAgentAvailability";

export function AgentAvailabilityGate({ children }: { children: ReactNode }) {
	const { data, isLoading, isFetching, isError, error, refetch } =
		useAgentAvailability();

	if (isError || data?.ok === false) {
		return (
			<div className="flex flex-1 items-center justify-center p-8">
				<div className="w-full max-w-lg">
					<AgentAvailabilityAlert
						issues={data?.issues ?? []}
						queryErrorMessage={isError ? error?.message : undefined}
						onRetry={() => void refetch()}
						isRetrying={isFetching}
					/>
				</div>
			</div>
		);
	}

	if (isLoading || !data) {
		return (
			<LoadingRow
				message="Checking CDF agents…"
				size={20}
				className="flex-1 flex-col justify-center p-8"
			/>
		);
	}

	return children;
}
