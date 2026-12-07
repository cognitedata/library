import type { SyntheticEvent } from "react";
import { useCallback, useState } from "react";

import type { CogniteFileViewerProps } from "./types";
import { useImageDisplay } from "./useFileViewerMedia";
import { computeBaseWidth, useViewport } from "./useViewport";
import { DefaultError, DefaultLoading } from "./ViewerFallbacks";

export interface ImageRendererProps
	extends Omit<
		CogniteFileViewerProps,
		"source" | "client" | "className" | "style"
	> {
	url: string;
	mimeType: string;
}

export function ImageRenderer(props: ImageRendererProps) {
	const {
		url,
		mimeType,
		rotation = 0,
		fitMode,
		width: explicitWidth,
		renderLoading,
		renderError,
		renderOverlay,
	} = props;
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
	if (displayError) {
		return renderError ? (
			renderError(displayError)
		) : (
			<DefaultError error={displayError} />
		);
	}
	if (!displayUrl) return renderLoading ? renderLoading() : <DefaultLoading />;

	const baseWidth = computeBaseWidth(
		fitMode,
		explicitWidth,
		containerDims,
		naturalSize
	);
	const imgWidth = baseWidth ?? naturalSize?.width;

	// Until we know image dimensions, render hidden to measure
	if (!imgWidth || !naturalSize) {
		return (
			<div ref={viewportRef} style={{ overflow: "hidden" }}>
				{renderLoading ? renderLoading() : <DefaultLoading />}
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
	const isSwapped = rotation === 90 || rotation === 270;
	const visualW = (isSwapped ? imgHeight : imgWidth) * currentZoom;
	const visualH = (isSwapped ? imgWidth : imgHeight) * currentZoom;

	return (
		<div
			ref={viewportRef}
			style={{ overflow: currentZoom > 1 ? "hidden" : "auto", cursor }}
		>
			<div
				style={{
					display: "inline-block",
					transform:
						effectivePan.x !== 0 || effectivePan.y !== 0
							? `translate(${effectivePan.x}px, ${effectivePan.y}px)`
							: undefined,
				}}
			>
				<div style={{ width: visualW, height: visualH, position: "relative" }}>
					<img
						src={displayUrl}
						alt=""
						style={{
							position: "absolute",
							width: imgWidth * currentZoom,
							top: "50%",
							left: "50%",
							transform: `translate(-50%, -50%) rotate(${rotation}deg)`,
						}}
						onLoad={handleLoad}
						onError={handleImageError}
					/>
					{renderOverlay &&
						naturalSize &&
						renderOverlay({
							width: visualW,
							height: visualH,
							originalWidth: naturalSize.width,
							originalHeight: naturalSize.height,
							pageNumber: 1,
							rotation,
						})}
				</div>
			</div>
		</div>
	);
}
