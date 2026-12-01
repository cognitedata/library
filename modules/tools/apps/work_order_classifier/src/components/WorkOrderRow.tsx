/**
 * Single work order row: truncated text, asset class badge, Classify button.
 */

import { Badge } from "@cognite/aura/components";
import { Button } from "@/components/ui";
import type { WorkOrder } from "../types";

const TEXT_PREVIEW_LENGTH = 150;

interface WorkOrderRowProps {
	workOrder: WorkOrder;
	selectedAssetClassWhenUnspecified?: string;
	onClassify: () => void;
	canClassify: boolean;
	isClassifying: boolean;
}

export function WorkOrderRow({
	workOrder,
	selectedAssetClassWhenUnspecified,
	onClassify,
	canClassify,
	isClassifying,
}: WorkOrderRowProps) {
	const text = workOrder.text ?? "";
	const displayText =
		text.length > TEXT_PREVIEW_LENGTH
			? `${text.slice(0, TEXT_PREVIEW_LENGTH)}...`
			: text;
	const assetClassDisplay =
		workOrder.asset_class && workOrder.asset_class !== "Unknown"
			? workOrder.asset_class
			: selectedAssetClassWhenUnspecified
				? `unspecified (use: ${selectedAssetClassWhenUnspecified})`
				: "unspecified";

	return (
		<tr className="grid grid-cols-[1fr_1fr_96px] gap-4 border-b border-border px-2 py-4 text-sm text-muted-foreground transition-colors hover:bg-accent/50">
			<td className="flex min-w-0 items-center truncate text-foreground">
				{displayText}
			</td>
			<td className="flex items-center">
				<Badge variant="secondary">{assetClassDisplay}</Badge>
			</td>
			<td className="flex items-center justify-center">
				{canClassify ? (
					<Button
						size="sm"
						disabled={isClassifying}
						onClick={onClassify}
						aria-label={`Classify work order: ${displayText.slice(0, 50)}`}
					>
						Classify
					</Button>
				) : (
					<span
						className="text-muted-foreground"
						aria-disabled="true"
						title={`No failure modes configured for '${assetClassDisplay}'`}
					>
						Classify (disabled)
					</span>
				)}
			</td>
		</tr>
	);
}
