import { ArrowLeft, Settings } from "lucide-react";
import { Button } from "@/components/ui";

interface ConfigurationPageHeaderProps {
	onBack: () => void;
}

/** Page title and navigation back to classification. */
export function ConfigurationPageHeader({
	onBack,
}: ConfigurationPageHeaderProps) {
	return (
		<header className="flex w-full min-w-0 flex-wrap items-center gap-3">
			<Button
				variant="secondary"
				size="sm"
				onClick={onBack}
				className="gap-1.5"
				aria-label="Back to Classify"
			>
				<ArrowLeft className="size-4" aria-hidden />
				Back
			</Button>
			<div className="h-5 w-px bg-border" aria-hidden />
			<div className="flex min-w-0 items-center gap-2">
				<Settings
					className="size-4 shrink-0 text-muted-foreground"
					aria-hidden
				/>
				<h1 className="text-base font-semibold leading-tight">Configuration</h1>
			</div>
			<p className="hidden text-sm text-muted-foreground sm:block">
				Configure the data model, work orders, asset classes and failure modes.
			</p>
		</header>
	);
}
