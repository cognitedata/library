/**
 * Work orders query configuration section – query/filter hint and textareas.
 */

import {
	Collapsible,
	CollapsibleContent,
	CollapsibleTrigger,
	Textarea,
} from "@/components/ui";
import { SettingsRow } from "../../components";
import type { ConfigData } from "../../types";

interface WorkOrdersQuerySectionProps {
	config: ConfigData;
	updateConfig: (key: keyof ConfigData, value: unknown) => void;
}

export function WorkOrdersQuerySection({
	config,
	updateConfig,
}: WorkOrdersQuerySectionProps) {
	return (
		<div className="space-y-0">
			<Collapsible className="mb-4 rounded-lg border border-border bg-muted/30">
				<CollapsibleTrigger className="flex w-full items-center justify-between px-4 py-3 text-left text-sm font-medium text-foreground hover:text-foreground/80 focus-visible:outline-none focus-visible:ring-[3px] focus-visible:ring-ring/50 rounded-lg">
					Query & filter hint
					<span className="text-muted-foreground">▼</span>
				</CollapsibleTrigger>
				<CollapsibleContent className="border-t border-border px-4 pb-4 pt-3">
					<div className="space-y-3 text-sm text-muted-foreground">
						<p>Sample query for listing work orders:</p>
						<pre className="overflow-x-auto rounded bg-muted p-3 font-mono text-xs">
							{`{
  items {
    externalId
    space
    name
    description
    longText
    aboutEquipment {
      catalogProfileDescription
    }
  }
}`}
						</pre>
						<p>
							Sample filter to restrict by asset classes (use{" "}
							<code className="rounded bg-muted px-1">
								{"work_order_filter_classes"}
							</code>
							):
						</p>
						<pre className="overflow-x-auto rounded bg-muted p-3 font-mono text-xs">
							{`mainAsset: {
  assetClass: {
    name: {
      in: {work_order_filter_classes}
    }
  }
}`}
						</pre>
						<p className="font-medium text-foreground">
							Variables you can use:
						</p>
						<ul className="list-inside list-disc space-y-1">
							<li>
								<code className="rounded bg-muted px-1">
									work_order_view_external_id
								</code>
								— External ID of the view (e.g. WorkOrder)
							</li>
							<li>
								<code className="rounded bg-muted px-1">
									work_order_instance_space
								</code>
								— Space where work orders are located
							</li>
							<li>
								<code className="rounded bg-muted px-1">
									work_order_text_fields
								</code>
								— Comma-separated fields to include
							</li>
							<li>
								<code className="rounded bg-muted px-1">work_order_filter</code>
								— Filter criteria (e.g. status, priority)
							</li>
							<li>
								<code className="rounded bg-muted px-1">
									work_order_filter_classes
								</code>
								— Substituted from the UI's asset class filter when fetching
								recent work orders.
							</li>
						</ul>
						<p className="font-medium text-foreground">Filter examples:</p>
						<ul className="list-inside list-disc space-y-1">
							<li>
								<code className="rounded bg-muted px-1">status: "OPEN"</code>—
								Only open work orders
							</li>
							<li>
								<code className="rounded bg-muted px-1">priority: "HIGH"</code>—
								Only high priority
							</li>
							<li>
								<code className="rounded bg-muted px-1">
									createdTime: {'{ gte: "2024-01-01" }'}
								</code>
								— Created after 1 Jan 2024
							</li>
							<li>
								<code className="rounded bg-muted px-1">
									mainAsset: {'{ externalId: "ASSET-001" }'}
								</code>
								— Work orders for a specific asset
							</li>
						</ul>
					</div>
				</CollapsibleContent>
			</Collapsible>
			<SettingsRow
				label="Work orders query"
				description="Defines which fields to retrieve from each work order. Use the hint above to see examples and available variables."
			>
				<Textarea
					id="wo-query"
					className="min-h-[100px] w-full font-mono text-sm"
					value={config.work_orders_query ?? ""}
					onChange={(e) => updateConfig("work_orders_query", e.target.value)}
					placeholder="{ items { externalId space name ... } }"
					aria-label="Work orders query"
				/>
			</SettingsRow>
			<SettingsRow
				label="Work orders filter"
				description="Optional filter to narrow down which work orders are fetched (e.g. by status, priority, or asset class)."
			>
				<Textarea
					id="wo-filter"
					className="min-h-[80px] w-full font-mono text-sm"
					value={config.work_orders_filter ?? ""}
					onChange={(e) => updateConfig("work_orders_filter", e.target.value)}
					placeholder="mainAsset: { assetClass: { ... } }"
					aria-label="Work orders filter"
				/>
			</SettingsRow>
		</div>
	);
}
