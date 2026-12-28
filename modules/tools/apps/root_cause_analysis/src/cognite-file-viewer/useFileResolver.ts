import type { CogniteClient } from "@cognite/sdk";
import { useEffect, useRef, useState } from "react";
import { useStableByKey } from "@/hooks/useStableByKey";
import { cdfTaskRunner } from "@/shared/utils/semaphore";
import { resolveFileDownloadConfig } from "./fileResolution";
import type { FileSource, UseFileResolverResult } from "./types";

const INITIAL: UseFileResolverResult = {
	isLoading: true,
	error: null,
};

/**
 * Resolves a CDF {@link FileSource} (`{ space, externalId }`) to a download URL and MIME type.
 */
export function useFileResolver(
	source: FileSource,
	client?: CogniteClient
): UseFileResolverResult {
	const [result, setResult] = useState<UseFileResolverResult>(INITIAL);
	// Callers may pass a fresh source object every render; only re-resolve when its contents change.
	const stableSource = useStableByKey(
		source,
		`${source.space}/${source.externalId}`
	);
	const cancelRef = useRef(0);
	const clientRef = useRef(client);

	useEffect(() => {
		clientRef.current = client;
	}, [client]);

	useEffect(() => {
		const id = ++cancelRef.current;
		const cancelled = () => id !== cancelRef.current;

		async function resolve() {
			setResult((prev) =>
				prev.url || prev.pdfData
					? { ...prev, isLoading: true, error: null }
					: INITIAL
			);

			try {
				const activeClient = clientRef.current;
				if (!activeClient) {
					throw new Error("CogniteClient is required to resolve files");
				}

				const [fileInfo] = await cdfTaskRunner.schedule(() =>
					activeClient.files.retrieve([
						{
							instanceId: {
								space: stableSource.space,
								externalId: stableSource.externalId,
							},
						},
					])
				);
				if (cancelled()) return;

				const resolved = await resolveFileDownloadConfig(
					activeClient,
					fileInfo
				);
				if (cancelled()) return;

				const instanceId = fileInfo.instanceId
					? {
							space: fileInfo.instanceId.space,
							externalId: fileInfo.instanceId.externalId,
						}
					: {
							space: stableSource.space,
							externalId: stableSource.externalId,
						};

				setResult({
					url: resolved.url,
					pdfData: resolved.pdfData,
					mimeType: resolved.mimeType,
					fileInfo,
					instanceId,
					isLoading: false,
					error: null,
				});
			} catch (err) {
				if (cancelled()) return;
				setResult({
					isLoading: false,
					error: err instanceof Error ? err : new Error(String(err)),
				});
			}
		}

		resolve();
	}, [stableSource]);

	return result;
}
