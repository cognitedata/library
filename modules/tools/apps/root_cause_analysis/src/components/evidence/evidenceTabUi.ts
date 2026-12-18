import {
	IconBell,
	IconChartLine,
	IconClipboardList,
	IconFile,
	IconTool,
} from "@tabler/icons-react";
import type { ComponentType } from "react";

import {
	type DataRetrievalTabKind,
	type EvidenceTabIconKey,
	getEvidenceTabMeta,
} from "@/services/dataRetrievalTypes";

const TAB_ICONS = {
	file: IconFile,
	chart: IconChartLine,
	clipboard: IconClipboardList,
	bell: IconBell,
	tool: IconTool,
} as const satisfies Record<
	EvidenceTabIconKey,
	ComponentType<{ className?: string }>
>;

export interface ResolvedEvidenceTabUi {
	label: string;
	emptyLabel: string;
	icon: ComponentType<{ className?: string }>;
}

/** Registry tab strings + React icon for a tab kind. */
export function resolveEvidenceTabUi(
	tab: DataRetrievalTabKind
): ResolvedEvidenceTabUi {
	const meta = getEvidenceTabMeta(tab);
	const emptyLabel =
		tab === "assets"
			? "No related equipment or assets were returned."
			: `No ${meta.label.toLowerCase()} were returned for this asset.`;
	return {
		...meta,
		emptyLabel,
		icon: TAB_ICONS[meta.icon],
	};
}
