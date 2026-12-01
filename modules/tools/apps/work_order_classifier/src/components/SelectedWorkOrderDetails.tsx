/**
 * Selected work order detail panel: name, IDs, description, asset class, optional fields, Classify/Clear actions.
 */

import {
	Button,
	Collapsible,
	CollapsibleContent,
	CollapsibleTrigger,
} from "@/components/ui";
import type { WorkOrder } from "../types";

const DESCRIPTION_TRUNCATE_LENGTH = 200;

const OPTIONAL_WO_DETAIL_KEYS: { key: string; label: string }[] = [
	{ key: "status", label: "Status" },
	{ key: "priority", label: "Priority" },
	{ key: "startTime", label: "Start time" },
	{ key: "endTime", label: "End time" },
	{ key: "createdTime", label: "Created" },
	{ key: "lastUpdatedTime", label: "Last updated" },
];

function formatOptionalValue(val: unknown): string {
	if (val == null) return "—";
	if (typeof val === "string") return val;
	if (typeof val === "number") return String(val);
	if (typeof val === "boolean") return val ? "Yes" : "No";
	if (val instanceof Date) return val.toISOString();
	return String(val);
}

function DetailRow({
	label,
	value,
	long = false,
}: {
	label: string;
	value: string;
	long?: boolean;
}) {
	if (long && value.length > DESCRIPTION_TRUNCATE_LENGTH) {
		return (
			<div>
				<span className="text-sm">
					<strong>{label}:</strong>{" "}
				</span>
				<Collapsible>
					<CollapsibleTrigger className="cursor-pointer text-sm text-muted-foreground underline hover:text-foreground">
						{value.slice(0, DESCRIPTION_TRUNCATE_LENGTH)}…
					</CollapsibleTrigger>
					<CollapsibleContent className="mt-1 whitespace-pre-wrap text-sm text-muted-foreground">
						{value}
					</CollapsibleContent>
				</Collapsible>
			</div>
		);
	}
	return (
		<p className="text-sm">
			<strong className="text-foreground">{label}:</strong> {value}
		</p>
	);
}

interface SelectedWorkOrderDetailsProps {
	workOrder: WorkOrder;
	onClassify: () => void;
	onClear: () => void;
	isClassifying: boolean;
}

export function SelectedWorkOrderDetails({
	workOrder,
	onClassify,
	onClear,
	isClassifying,
}: SelectedWorkOrderDetailsProps) {
	const description =
		(workOrder.description ?? workOrder.text ?? "").trim() || "—";
	const descriptionLong =
		description !== "—" && description.length > DESCRIPTION_TRUNCATE_LENGTH;
	const fullText = workOrder.text?.trim() ?? "";
	const hasDistinctText =
		fullText !== "" && (workOrder.description ?? "").trim() !== fullText;

	return (
		<section
			className="rounded-lg border border-border bg-muted/30 p-4"
			aria-label="Selected work order details"
		>
			<div className="flex flex-col gap-2">
				<h4 className="text-sm font-medium">Selected work order</h4>
				<div className="flex flex-col gap-1 text-sm text-muted-foreground">
					<DetailRow
						label="Name"
						value={workOrder.name ?? workOrder.externalId ?? "—"}
					/>
					<DetailRow label="External ID" value={workOrder.externalId ?? "—"} />
					{workOrder.id != null &&
						String(workOrder.id) !== (workOrder.externalId ?? "") && (
							<DetailRow label="ID" value={String(workOrder.id)} />
						)}
					{workOrder.space != null && workOrder.space !== "" && (
						<DetailRow label="Space" value={String(workOrder.space)} />
					)}
					<DetailRow
						label="Description"
						value={description}
						long={descriptionLong}
					/>
					<DetailRow
						label="Asset class"
						value={
							workOrder.asset_class && workOrder.asset_class !== "Unknown"
								? workOrder.asset_class
								: "unspecified"
						}
					/>
					{hasDistinctText && (
						<DetailRow
							label="Full text"
							value={fullText}
							long={(workOrder.text?.length ?? 0) > DESCRIPTION_TRUNCATE_LENGTH}
						/>
					)}
					{OPTIONAL_WO_DETAIL_KEYS.map(({ key, label }) => {
						const val = workOrder[key];
						if (val == null || val === "") return null;
						return (
							<DetailRow
								key={key}
								label={label}
								value={formatOptionalValue(val)}
							/>
						);
					})}
				</div>
				<div className="flex flex-wrap gap-2">
					<Button
						size="sm"
						disabled={isClassifying}
						onClick={onClassify}
						aria-label={
							isClassifying
								? "Classification in progress"
								: "Classify this work order"
						}
					>
						{isClassifying ? "Classifying..." : "Classify"}
					</Button>
					<Button
						variant="outline"
						size="sm"
						onClick={onClear}
						aria-label="Clear selected work order"
					>
						Clear selection
					</Button>
				</div>
			</div>
		</section>
	);
}
