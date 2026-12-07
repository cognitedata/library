import {
	IconAlertTriangle,
	IconBell,
	IconFileReport,
	IconTool,
} from "@tabler/icons-react";

import type { StartingPointNotification } from "@/types/startingPoint";

export interface ReportSummaryAsset {
	name: string;
	sourceId?: string;
	space: string;
	externalId: string;
	description?: string;
}

export interface ReportSummaryPanelProps {
	title: string;
	generatedAt: string;
	problemDescription: string;
	asset: ReportSummaryAsset;
	notification?: StartingPointNotification;
}

export function ReportSummaryPanel({
	title,
	generatedAt,
	problemDescription,
	asset,
	notification,
}: ReportSummaryPanelProps) {
	return (
		<section className="space-y-4 px-6 py-5 print:break-inside-avoid">
			<header className="flex items-start gap-3 border-b border-border/60 pb-4 print:border-gray-200">
				<div className="flex size-9 shrink-0 items-center justify-center rounded-md border border-border bg-background print:border-gray-300 print:bg-white">
					<IconFileReport
						className="size-5 text-primary print:text-gray-700"
						aria-hidden
					/>
				</div>
				<div className="min-w-0">
					<h1 className="text-xl font-semibold text-foreground print:text-black">
						{title}
					</h1>
					<p className="mt-0.5 text-xs text-muted-foreground print:text-gray-600">
						Generated {generatedAt}
					</p>
				</div>
			</header>

			<div className="space-y-3">
				<div>
					<h2 className="mb-1 flex items-center gap-1.5 text-xs font-semibold uppercase tracking-wide text-muted-foreground print:text-gray-600">
						<IconAlertTriangle className="size-3.5 shrink-0" aria-hidden />
						Problem statement
					</h2>
					<p className="text-sm leading-relaxed text-foreground print:text-black">
						{problemDescription.trim() || "—"}
					</p>
				</div>

				<div>
					<h2 className="mb-1 flex items-center gap-1.5 text-xs font-semibold uppercase tracking-wide text-muted-foreground print:text-gray-600">
						<IconTool className="size-3.5 shrink-0" aria-hidden />
						Asset
					</h2>
					<div className="space-y-0.5 text-sm">
						<p className="font-medium text-foreground print:text-black">
							{asset.name}
						</p>
						{asset.sourceId && (
							<p className="text-muted-foreground print:text-gray-600">
								Source ID: {asset.sourceId}
							</p>
						)}
						<p className="font-mono text-xs text-muted-foreground print:text-gray-500">
							{asset.space}:{asset.externalId}
						</p>
						{asset.description && (
							<p className="text-sm text-muted-foreground print:text-gray-700">
								{asset.description}
							</p>
						)}
					</div>
				</div>

				{notification ? (
					<div>
						<h2 className="mb-1 flex items-center gap-1.5 text-xs font-semibold uppercase tracking-wide text-muted-foreground print:text-gray-600">
							<IconBell className="size-3.5 shrink-0" aria-hidden />
							Notification
						</h2>
						<div className="space-y-0.5 text-sm">
							<p className="font-medium text-foreground print:text-black">
								{notification.title || notification.externalId}
							</p>
							{notification.description?.trim() ? (
								<p className="text-sm text-muted-foreground print:text-gray-700">
									{notification.description.trim()}
								</p>
							) : null}
							{notification.dueDate?.trim() ? (
								<p className="text-muted-foreground print:text-gray-600">
									Date: {notification.dueDate.trim()}
								</p>
							) : null}
							<p className="font-mono text-xs text-muted-foreground print:text-gray-500">
								{notification.space}:{notification.externalId}
							</p>
						</div>
					</div>
				) : null}
			</div>
		</section>
	);
}
