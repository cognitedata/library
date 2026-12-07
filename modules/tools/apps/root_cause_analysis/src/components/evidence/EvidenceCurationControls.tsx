import { Badge } from "@cognite/aura/components/badge";
import { Button } from "@cognite/aura/components/button";
import {
	Tooltip,
	TooltipContent,
	TooltipTrigger,
} from "@cognite/aura/components/tooltip";
import { useEffect, useRef } from "react";

import type { InstanceRef } from "@/services/dataRetrievalTypes";
import type { RelatedAssetRef } from "@/types/evidence";
import type { EvidenceKind } from "@/utils/curateEvidence";
import { evidenceItemKey } from "@/utils/evidenceItemKey";

export interface EvidenceIncludeControlProps {
	label: string;
	items: InstanceRef[] | RelatedAssetRef[];
	cacheKey: string;
	isEvidenceRemoved: (
		cacheKey: string,
		kind: EvidenceKind,
		itemKey: string
	) => boolean;
	kind: EvidenceKind;
	includeAll?: boolean;
	showCount?: boolean;
	onToggle: (include: boolean) => void;
}

export function EvidenceIncludeControl({
	label,
	items,
	cacheKey,
	kind,
	isEvidenceRemoved,
	includeAll = false,
	showCount = false,
	onToggle,
}: EvidenceIncludeControlProps) {
	const checkboxRef = useRef<HTMLInputElement>(null);
	const selectedCount = items.filter(
		(file) =>
			!isEvidenceRemoved(
				cacheKey,
				kind,
				evidenceItemKey(file.space, file.externalId)
			)
	).length;
	const isPartial = selectedCount > 0 && selectedCount < items.length;

	useEffect(() => {
		if (checkboxRef.current) {
			checkboxRef.current.indeterminate = isPartial;
		}
	}, [isPartial]);

	return (
		<label className="flex shrink-0 items-center gap-1.5 pr-2 text-xs text-muted-foreground">
			<input
				ref={checkboxRef}
				type="checkbox"
				checked={selectedCount === items.length}
				onChange={(event) => onToggle(event.target.checked)}
				aria-label={`Include ${includeAll ? "all " : ""}${label} in RCA`}
				className="h-3.5 w-3.5 rounded border-border accent-primary"
			/>
			<span className="sr-only">
				Include {includeAll ? "all " : ""}
				{label} in RCA
			</span>
			{showCount && (
				<Tooltip>
					<TooltipTrigger
						render={
							<Badge variant="secondary">
								{selectedCount}/{items.length}
							</Badge>
						}
					/>
					<TooltipContent>
						{selectedCount} of {items.length} available {label.toLowerCase()}{" "}
						will be used in the root cause analysis.
					</TooltipContent>
				</Tooltip>
			)}
		</label>
	);
}

export interface ShowRemovedEvidenceControlProps {
	showRemoved: boolean;
	onChange: (showRemoved: boolean) => void;
}

export function ShowRemovedEvidenceControl({
	showRemoved,
	onChange,
}: ShowRemovedEvidenceControlProps) {
	return (
		<Tooltip key={showRemoved ? "hide-removed" : "show-removed"}>
			<TooltipTrigger
				render={
					<Button
						variant="outline"
						aria-label={
							showRemoved ? "Show only included evidence" : "Show all evidence"
						}
						onClick={() => onChange(!showRemoved)}
					>
						{showRemoved ? "Show only included evidence" : "Show all evidence"}
					</Button>
				}
			/>
			<TooltipContent>
				{showRemoved
					? "Shows only evidence included in the RCA."
					: "Shows included and excluded evidence. Excluded evidence remains out of the RCA."}
			</TooltipContent>
		</Tooltip>
	);
}
