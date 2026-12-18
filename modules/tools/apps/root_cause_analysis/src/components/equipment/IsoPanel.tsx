import type { ReactNode } from "react";
import { cn } from "@/lib/utils";

interface IsoPanelProps {
	icon: ReactNode;
	title: string;
	subtitle?: string;
	muted?: boolean;
	children: ReactNode;
}

export function IsoPanel({
	icon,
	title,
	subtitle,
	muted = false,
	children,
}: IsoPanelProps) {
	return (
		<section
			className={cn(
				"rounded-lg border p-5",
				muted ? "border-border/50 bg-muted/10" : "border-border bg-background"
			)}
		>
			<h2
				className={cn(
					"flex items-center gap-2 text-xl font-semibold text-foreground",
					subtitle ? "mb-1" : "mb-3"
				)}
			>
				{icon}
				{title}
			</h2>
			{subtitle && (
				<p className="mb-4 text-xs leading-relaxed text-muted-foreground">
					{subtitle}
				</p>
			)}
			{children}
		</section>
	);
}

export function IsoUnrecognisedClassFallback({ subject }: { subject: string }) {
	return (
		<p className="text-xs italic text-muted-foreground">
			Equipment class not recognised — unable to display {subject}.
		</p>
	);
}
