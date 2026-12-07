import { IconTag } from "@tabler/icons-react";
import { useMemo } from "react";
import {
	getEquipmentProfile,
	type ISOEquipmentProfile,
} from "@/data/iso14224Reference";
import { FailureModeMatrixPanel } from "./FailureModeMatrixPanel";
import { FailureModesPanel } from "./FailureModesPanel";
import { ReferenceAnnexPanels } from "./ReferenceAnnexPanels";

interface ISO14224PanelsProps {
	isoClassHint: string | undefined;
}

export function ISO14224Panels({ isoClassHint }: ISO14224PanelsProps) {
	const profile = useMemo(
		() => getEquipmentProfile(isoClassHint),
		[isoClassHint]
	);

	return (
		<div className="space-y-5">
			<EquipmentClassPanel profile={profile} isoClassHint={isoClassHint} />
			<FailureModesPanel profile={profile} />
			<FailureModeMatrixPanel profile={profile} />
			<ReferenceAnnexPanels />
		</div>
	);
}

function EquipmentClassPanel({
	profile,
	isoClassHint,
}: {
	profile: ISOEquipmentProfile | null;
	isoClassHint: string | undefined;
}) {
	return (
		<section className="rounded-lg border border-border bg-background p-5">
			<h2 className="mb-3 flex items-center gap-2 text-xl font-semibold text-foreground">
				<IconTag className="h-4 w-4 text-muted-foreground" aria-hidden />
				ISO 14224 equipment class
			</h2>
			<div className="flex flex-wrap items-start gap-3">
				<div className="inline-flex shrink-0 items-center gap-2 rounded-lg border border-blue-200 bg-blue-50 px-3 py-2 text-xs font-semibold text-blue-600">
					{profile?.classLabel ?? isoClassHint ?? "—"}
				</div>
				<div className="min-w-0 flex-1">
					<p className="text-xs leading-relaxed text-muted-foreground">
						{profile?.taxonomyLevel ??
							"ISO 14224:2016 — Equipment classification unavailable."}
					</p>
					{profile && (
						<p className="mt-1 text-xs italic text-muted-foreground/70">
							{profile.isoTableRef}
						</p>
					)}
				</div>
			</div>
		</section>
	);
}
