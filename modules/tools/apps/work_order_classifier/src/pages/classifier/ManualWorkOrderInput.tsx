import { Label } from "@cognite/aura/components";
import { getAppConfig } from "@/app-config/runtime";
import {
	Button,
	Select,
	SelectContent,
	SelectItem,
	SelectTrigger,
	SelectValue,
	Textarea,
} from "@/components/ui";

function sampleWorkOrders() {
	return getAppConfig().sampleWorkOrders;
}

interface ManualWorkOrderInputProps {
	workOrderText: string;
	onWorkOrderTextChange: (value: string) => void;
	assetClassNames: string[];
	selectedAssetClass: string;
	onAssetClassChange: (value: string) => void;
	canClassify: boolean;
	isClassifying: boolean;
	onClassify: () => void;
}

export function ManualWorkOrderInput({
	workOrderText,
	onWorkOrderTextChange,
	assetClassNames,
	selectedAssetClass,
	onAssetClassChange,
	canClassify,
	isClassifying,
	onClassify,
}: ManualWorkOrderInputProps) {
	return (
		<>
			<Textarea
				className="min-h-[160px] w-full font-mono text-sm"
				placeholder="Paste work order text..."
				value={workOrderText}
				onChange={(e) => onWorkOrderTextChange(e.target.value)}
				onKeyDown={(e) => {
					if ((e.ctrlKey || e.metaKey) && e.key === "Enter") {
						e.preventDefault();
						if (canClassify && !isClassifying) onClassify();
					}
				}}
				aria-label="Work order text input"
				aria-describedby="classify-keyboard-hint"
			/>
			<div className="-mt-2 flex flex-wrap items-center justify-between gap-x-4 gap-y-1">
				<p
					id="classify-keyboard-hint"
					className="text-[11px] text-muted-foreground"
				>
					Press{" "}
					<kbd className="rounded border border-border bg-muted px-1 py-0.5 font-mono text-[10px]">
						Ctrl
					</kbd>
					+
					<kbd className="rounded border border-border bg-muted px-1 py-0.5 font-mono text-[10px]">
						↵ Enter
					</kbd>{" "}
					to classify
				</p>
				<div className="flex flex-wrap items-center gap-1.5">
					<span className="text-[11px] text-muted-foreground">
						Try a sample:
					</span>
					{sampleWorkOrders().map((sample) => (
						<Button
							key={sample.label}
							type="button"
							variant="outline"
							size="sm"
							onClick={() => onWorkOrderTextChange(sample.text)}
							className="h-6 px-2 text-[11px]"
							aria-label={`Load sample: ${sample.label}`}
						>
							{sample.label}
						</Button>
					))}
				</div>
			</div>
			<div>
				<Label htmlFor="classifier-asset-class" className="block">
					Asset Class
				</Label>
				<div className="flex w-fit items-center gap-2 mt-1">
					<Select value={selectedAssetClass} onValueChange={onAssetClassChange}>
						<SelectTrigger
							id="classifier-asset-class"
							className="w-full max-w-xs"
						>
							<SelectValue />
						</SelectTrigger>
						<SelectContent>
							{assetClassNames.map((name) => (
								<SelectItem key={name} value={name}>
									{name}
								</SelectItem>
							))}
						</SelectContent>
					</Select>
					<Button
						variant="default"
						size="default"
						className="shrink-0 min-w-[7.5rem]"
						disabled={!canClassify || isClassifying}
						onClick={onClassify}
						aria-label={
							isClassifying
								? "Classification in progress"
								: "Classify work order"
						}
					>
						{isClassifying ? "Classifying..." : "Classify"}
					</Button>
				</div>
				{selectedAssetClass === "Unknown" && (
					<p className="mt-1.5 text-[11px] text-warning-foreground">
						Classification will use generic failure modes. Select an asset class
						for more accurate results.
					</p>
				)}
			</div>
		</>
	);
}
