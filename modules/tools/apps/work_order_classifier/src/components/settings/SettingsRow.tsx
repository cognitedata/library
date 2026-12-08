/**
 * Two-column settings row: description on the left, input on the right.
 * Makes the page scannable so users don't have to guess what each setting does.
 */

import { Label } from "@cognite/aura/components";
import type { ReactNode } from "react";
import { cn } from "@/utils/ui";

interface SettingsRowProps {
	label: string;
	description?: string;
	/** id of the form control this row labels */
	htmlFor?: string;
	children: ReactNode;
	className?: string;
}

export function SettingsRow({
	label,
	description,
	htmlFor,
	children,
	className,
}: SettingsRowProps) {
	return (
		<div
			className={cn(
				"grid gap-4 border-b border-border py-4 last:border-b-0 sm:grid-cols-[1fr,minmax(0,28rem)] sm:items-start",
				className
			)}
		>
			<div className="min-w-0">
				<Label htmlFor={htmlFor}>{label}</Label>
				{description && (
					<p className="mt-0.5 text-sm text-muted-foreground">{description}</p>
				)}
			</div>
			<div className="min-w-0">{children}</div>
		</div>
	);
}
