import { useEffect, useRef, useState } from "react";

import { decodeTiffFirstPage } from "./decodeTiff";
import { isTiffMimeType } from "./mimeTypes";

export async function fetchCheckedResponse(url: string): Promise<Response> {
	const response = await fetch(url);
	if (!response.ok) {
		throw new Error(`HTTP ${response.status}`);
	}
	return response;
}

interface ImageDisplayState {
	displayUrl: string | null;
	naturalSize: { width: number; height: number } | null;
	error: Error | null;
}

/** Fetches an image download URL as a blob, decoding TIFF client-side or managing an object URL. */
export function useImageDisplay(
	url: string,
	mimeType: string
): ImageDisplayState {
	const isTiff = isTiffMimeType(mimeType);
	const [state, setState] = useState<ImageDisplayState>({
		displayUrl: null,
		naturalSize: null,
		error: null,
	});
	const objectUrlRef = useRef<string | null>(null);
	const [prevInput, setPrevInput] = useState({ url, isTiff });

	if (url !== prevInput.url || isTiff !== prevInput.isTiff) {
		setPrevInput({ url, isTiff });
		setState({ displayUrl: null, naturalSize: null, error: null });
	}

	useEffect(() => {
		let cancelled = false;

		fetchCheckedResponse(url)
			.then((res) => res.blob())
			.then(async (blob) => {
				if (cancelled) return;

				if (isTiff) {
					const decoded = await decodeTiffFirstPage(blob);
					if (cancelled) return;
					setState({
						displayUrl: decoded.dataUrl,
						naturalSize: { width: decoded.width, height: decoded.height },
						error: null,
					});
					return;
				}

				const objectUrl = URL.createObjectURL(blob);
				objectUrlRef.current = objectUrl;
				setState({ displayUrl: objectUrl, naturalSize: null, error: null });
			})
			.catch((err) => {
				if (!cancelled) {
					setState({
						displayUrl: null,
						naturalSize: null,
						error: err instanceof Error ? err : new Error(String(err)),
					});
				}
			});

		return () => {
			cancelled = true;
			if (objectUrlRef.current) {
				URL.revokeObjectURL(objectUrlRef.current);
				objectUrlRef.current = null;
			}
		};
	}, [url, isTiff]);

	return state;
}

interface TextFileContentState {
	content: string | null;
	error: Error | null;
}

/** Fetches plain-text content from a resolved download URL. */
export function useTextFileContent(url: string): TextFileContentState {
	const [state, setState] = useState<TextFileContentState>({
		content: null,
		error: null,
	});
	const [prevUrl, setPrevUrl] = useState(url);

	if (url !== prevUrl) {
		setPrevUrl(url);
		setState({ content: null, error: null });
	}

	useEffect(() => {
		let cancelled = false;
		fetchCheckedResponse(url)
			.then((res) => res.text())
			.then((text) => {
				if (!cancelled) setState({ content: text, error: null });
			})
			.catch((err) => {
				if (!cancelled) {
					setState({
						content: null,
						error: err instanceof Error ? err : new Error(String(err)),
					});
				}
			});
		return () => {
			cancelled = true;
		};
	}, [url]);

	return state;
}
