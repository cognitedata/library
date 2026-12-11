import { Button } from "@cognite/aura/components/button";
import { useEffect, useRef } from "react";

import { IntakeSelectionForm } from "@/components/incident/IntakeSelectionForm";
import { PageShell } from "@/components/layout/Navigation";
import { useIncidentIntakeViewModel } from "@/hooks/useIncidentIntakeViewModel";

export function IncidentIntake() {
	const vm = useIncidentIntakeViewModel();
	const { showUnifiedSearch, needsManualAsset, canStart, startInvestigation } =
		vm;

	const problemDescriptionRef = useRef<HTMLTextAreaElement>(null);
	const prevShowUnifiedSearchRef = useRef(showUnifiedSearch);

	useEffect(() => {
		const wasShowingSearch = prevShowUnifiedSearchRef.current;
		prevShowUnifiedSearchRef.current = showUnifiedSearch;
		if (wasShowingSearch && !showUnifiedSearch && !needsManualAsset) {
			problemDescriptionRef.current?.focus();
		}
	}, [showUnifiedSearch, needsManualAsset]);

	return (
		<PageShell
			title="Start investigation"
			description="Search for an asset or notification, describe the problem, and start the investigation."
		>
			<div className="flex flex-col gap-6">
				<IntakeSelectionForm
					vm={vm}
					enabled
					idPrefix="intake"
					problemDescriptionRef={problemDescriptionRef}
				/>

				<Button disabled={!canStart} onClick={startInvestigation}>
					Start investigation
				</Button>
			</div>
		</PageShell>
	);
}
