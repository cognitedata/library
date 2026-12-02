import { Label } from "@cognite/aura/components";
import { ChevronDown } from "lucide-react";
import {
	buttonVariants,
	DropdownMenu,
	DropdownMenuCheckboxItem,
	DropdownMenuContent,
	DropdownMenuTrigger,
} from "@/components/ui";
import { cn } from "@/utils/ui";

interface RecentAssetClassFilterProps {
	assetClassNames: string[];
	recentAssetClasses: string[];
	onRecentAssetClassesChange: (updater: (prev: string[]) => string[]) => void;
}

function filterLabel(recentAssetClasses: string[]): string {
	if (recentAssetClasses.length === 0) return "All asset classes";
	if (recentAssetClasses.length === 1) return recentAssetClasses[0];
	return `${recentAssetClasses.length} selected`;
}

export function RecentAssetClassFilter({
	assetClassNames,
	recentAssetClasses,
	onRecentAssetClassesChange,
}: RecentAssetClassFilterProps) {
	return (
		<div>
			<Label htmlFor="classifier-asset-filter" className="block">
				Asset filter
			</Label>
			<DropdownMenu>
				<DropdownMenuTrigger
					id="classifier-asset-filter"
					className={cn(
						buttonVariants({ variant: "outline", size: "default" }),
						"mt-1 min-w-48 justify-between font-normal"
					)}
					aria-label={`Asset filter: ${filterLabel(recentAssetClasses)}`}
				>
					<span className="truncate">{filterLabel(recentAssetClasses)}</span>
					<ChevronDown
						className="ml-2 size-4 shrink-0 opacity-50"
						aria-hidden
					/>
				</DropdownMenuTrigger>
				<DropdownMenuContent
					align="start"
					className="max-h-64 min-w-48 overflow-y-auto"
				>
					{assetClassNames
						.filter((name) => name !== "Unknown")
						.map((name) => (
							<DropdownMenuCheckboxItem
								key={name}
								checked={recentAssetClasses.includes(name)}
								onCheckedChange={(checked) => {
									onRecentAssetClassesChange((prev) =>
										checked
											? [...prev, name]
											: prev.filter((item) => item !== name)
									);
								}}
							>
								{name}
							</DropdownMenuCheckboxItem>
						))}
				</DropdownMenuContent>
			</DropdownMenu>
		</div>
	);
}
