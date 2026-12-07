import type { FC } from "react";
import { lazy, Suspense } from "react";

import { ImageRenderer } from "./ImageRenderer";
import { loadPdfRendererModule } from "./loadPdfRenderer";
import { getViewerType } from "./mimeTypes";
import { OutlookMessageRenderer } from "./OutlookMessageRenderer";
import { TextRenderer } from "./TextRenderer";
import type { CogniteFileViewerProps } from "./types";
import { useFileResolver } from "./useFileResolver";
import {
	DefaultError,
	DefaultLoading,
	DefaultUnsupported,
} from "./ViewerFallbacks";

const LazyPdfRenderer = lazy(() =>
	loadPdfRendererModule().then((module) => ({ default: module.PdfRenderer }))
);

export const CogniteFileViewer: FC<CogniteFileViewerProps> = (props) => {
	const {
		source,
		client,
		renderLoading,
		renderError,
		renderUnsupported,
		className,
		style,
	} = props;

	const { url, pdfData, mimeType, instanceId, isLoading, error } =
		useFileResolver(source, client);

	const viewerType = getViewerType(mimeType);
	const rotation = props.rotation ?? 0;

	// -- Loading (keep showing resolved content while re-fetching) --
	if (isLoading && !url && !pdfData) {
		return (
			<div className={className} style={style}>
				{renderLoading ? renderLoading() : <DefaultLoading />}
			</div>
		);
	}

	// -- Error --
	if (error || (!url && !pdfData)) {
		return (
			<div className={className} style={style}>
				{renderError ? (
					renderError(error ?? new Error("No URL resolved"))
				) : (
					<DefaultError error={error ?? new Error("No URL resolved")} />
				)}
			</div>
		);
	}

	// -- Render by type --
	const renderContent = () => {
		const missingUrl = renderError ? (
			renderError(new Error("No URL resolved"))
		) : (
			<DefaultError error={new Error("No URL resolved")} />
		);
		switch (viewerType) {
			case "pdf":
				return (
					<Suspense
						fallback={renderLoading ? renderLoading() : <DefaultLoading />}
					>
						<LazyPdfRenderer
							{...props}
							url={url}
							pdfData={pdfData}
							instanceId={instanceId}
							rotation={rotation}
						/>
					</Suspense>
				);
			case "image":
				return url ? (
					<ImageRenderer
						{...props}
						url={url}
						mimeType={mimeType ?? ""}
						rotation={rotation}
					/>
				) : (
					missingUrl
				);
			case "text":
				return url ? <TextRenderer url={url} /> : missingUrl;
			case "email":
				return url ? (
					<OutlookMessageRenderer
						url={url}
						renderLoading={renderLoading}
						renderError={renderError}
					/>
				) : (
					missingUrl
				);
			default:
				return renderUnsupported ? (
					renderUnsupported(mimeType)
				) : (
					<DefaultUnsupported mimeType={mimeType} />
				);
		}
	};

	return (
		<div className={className} style={style}>
			{renderContent()}
		</div>
	);
};
