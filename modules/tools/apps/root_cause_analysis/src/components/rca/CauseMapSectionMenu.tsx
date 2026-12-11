import {
	DropdownMenu,
	DropdownMenuContent,
	DropdownMenuItem,
	DropdownMenuTrigger,
} from "@cognite/aura/components/dropdown-menu";
import { IconDots } from "@tabler/icons-react";

export function CauseMapSectionMenu({
	showRejected,
	onToggleRejected,
}: {
	showRejected: boolean;
	onToggleRejected: () => void;
}) {
	return (
		<DropdownMenu>
			<DropdownMenuTrigger
				type="button"
				className="p-0.5 rounded hover:bg-muted/60 text-muted-foreground/50 hover:text-muted-foreground transition-colors cursor-pointer"
			>
				<IconDots className="w-3.5 h-3.5" />
			</DropdownMenuTrigger>
			<DropdownMenuContent align="end" className="min-w-[120px]">
				<DropdownMenuItem onClick={onToggleRejected} className="text-xs">
					{showRejected ? "Hide rejected" : "View all"}
				</DropdownMenuItem>
			</DropdownMenuContent>
		</DropdownMenu>
	);
}
