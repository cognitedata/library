import type { SyntheticEvent } from "react";
import { useCallback, useState } from "react";

import { PanZoomViewport } from "./PanZoomViewport";
import type { CogniteFileViewerProps } from "./types";
import { useImageDisplay } from "./useFileViewerMedia";
import { computeBaseWidth, useViewport } from "./useViewport";

export interface ImageRendererProps
	extends Omit<
		CogniteFileViewerProps,
		"source" | "client" | "className" | "style" | "renderUnsupported"
	> {
	url: string;
	mimeType: string;
}

export function ImageRenderer(props: ImageRendererProps) {
	const { url, mimeType, fitMode, renderLoading, renderError } = props;
	const { currentZoom, effectivePan, containerDims, viewportRef, cursor } =
		useViewport(props);

	const {
		displayUrl,
		naturalSize: decodedSize,
		error,
	} = useImageDisplay(url, mimeType);
	const [measuredSize, setMeasuredSize] = useState<{
		width: number;
		height: number;
	} | null>(null);
	const [loadError, setLoadError] = useState<Error | null>(null);
	const [prevUrl, setPrevUrl] = useState(url);

	if (url !== prevUrl) {
		setPrevUrl(url);
		setMeasuredSize(null);
		setLoadError(null);
	}

	const naturalSize = decodedSize ?? measuredSize;

	const handleLoad = useCallback((e: SyntheticEvent<HTMLImageElement>) => {
		setMeasuredSize({
			width: e.currentTarget.naturalWidth,
			height: e.currentTarget.naturalHeight,
		});
	}, []);

	const handleImageError = useCallback(() => {
		setLoadError(new Error("Failed to decode image for preview"));
	}, []);

	const displayError = error ?? loadError;
	if (displayError) return renderError(displayError);
	if (!displayUrl) return renderLoading();

	const baseWidth = computeBaseWidth(fitMode, containerDims);
	const imgWidth = baseWidth ?? naturalSize?.width;

	// Until we know image dimensions, render hidden to measure
	if (!imgWidth || !naturalSize) {
		return (
			<div ref={viewportRef} style={{ overflow: "hidden" }}>
				{renderLoading()}
				<img
					src={displayUrl}
					alt=""
					style={{
						position: "absolute",
						visibility: "hidden",
						pointerEvents: "none",
					}}
					onLoad={handleLoad}
					onError={handleImageError}
				/>
			</div>
		);
	}

	const imgHeight = imgWidth * (naturalSize.height / naturalSize.width);
	const visualW = imgWidth * currentZoom;
	const visualH = imgHeight * currentZoom;

	return (
		<PanZoomViewport
			viewportRef={viewportRef}
			currentZoom={currentZoom}
			cursor={cursor}
			effectivePan={effectivePan}
		>
			<div style={{ width: visualW, height: visualH, position: "relative" }}>
				<img
					src={displayUrl}
					alt=""
					style={{
						position: "absolute",
						width: visualW,
						top: "50%",
						left: "50%",
						transform: "translate(-50%, -50%)",
					}}
					onLoad={handleLoad}
					onError={handleImageError}
				/>
			</div>
		</PanZoomViewport>
	);
}
