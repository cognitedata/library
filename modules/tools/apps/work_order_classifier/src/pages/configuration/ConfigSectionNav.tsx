import type { LucideIcon } from "lucide-react";
import { Button } from "@/components/ui";
import { cn } from "@/utils/ui";

export interface ConfigNavItem<T extends string> {
	id: T;
	label: string;
	icon: LucideIcon;
}

export function ConfigSectionNav<T extends string>({
	items,
	activeSection,
	onSelect,
}: {
	items: ConfigNavItem<T>[];
	activeSection: T;
	onSelect: (id: T) => void;
}) {
	return (
		<nav
			className="w-full shrink-0 md:w-48 self-start rounded-lg border border-border bg-card p-1.5"
			aria-label="Configuration sections"
		>
			{items.map(({ id, label, icon: Icon }) => (
				<Button
					key={id}
					type="button"
					variant={activeSection === id ? "default" : "ghost"}
					onClick={() => onSelect(id)}
					aria-current={activeSection === id ? "page" : undefined}
					className={cn(
						"h-auto w-full justify-start gap-2.5 px-3 py-2 font-medium",
						activeSection === id ? "" : "text-muted-foreground"
					)}
				>
					<Icon className="size-4 shrink-0" aria-hidden="true" />
					{label}
				</Button>
			))}
		</nav>
	);
}
