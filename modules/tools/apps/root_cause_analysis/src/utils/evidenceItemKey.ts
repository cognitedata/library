import { instanceKey } from "@/utils/cdfDirectRef";

export function evidenceItemKey(space: string, externalId: string): string {
	return instanceKey({ space, externalId });
}
