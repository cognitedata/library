import { useEffect, useState } from "react";

import { type ParsedOutlookMessage, parseOutlookMsg } from "./parseOutlookMsg";

export interface OutlookMessageState {
	message: ParsedOutlookMessage | null;
	error: Error | null;
}

/** Fetches and parses an Outlook .msg file from a resolved download URL. */
export function useOutlookMessage(url: string): OutlookMessageState {
	const [message, setMessage] = useState<ParsedOutlookMessage | null>(null);
	const [error, setError] = useState<Error | null>(null);

	useEffect(() => {
		let cancelled = false;

		fetch(url)
			.then((response) => {
				if (!response.ok) throw new Error(`HTTP ${response.status}`);
				return response.arrayBuffer();
			})
			.then((buffer) => {
				if (cancelled) return;
				setMessage(parseOutlookMsg(buffer));
				setError(null);
			})
			.catch((err) => {
				if (!cancelled) {
					setMessage(null);
					setError(err instanceof Error ? err : new Error(String(err)));
				}
			});

		return () => {
			cancelled = true;
		};
	}, [url]);

	return { message, error };
}
