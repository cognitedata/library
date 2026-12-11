import type { FC } from "react";
import { lazy, Suspense } from "react";

import { ImageRenderer } from "./ImageRenderer";
import { loadPdfRendererModule } from "./loadPdfRenderer";
import { getViewerType } from "./mimeTypes";
import { OutlookMessageRenderer } from "./OutlookMessageRenderer";
import { TextRenderer } from "./TextRenderer";
import type { CogniteFileViewerProps } from "./types";
import { useFileResolver } from "./useFileResolver";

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

	// -- Loading (keep showing resolved content while re-fetching) --
	if (isLoading && !url && !pdfData) {
		return (
			<div className={className} style={style}>
				{renderLoading()}
			</div>
		);
	}

	// -- Error --
	if (error || (!url && !pdfData)) {
		return (
			<div className={className} style={style}>
				{renderError(error ?? new Error("No URL resolved"))}
			</div>
		);
	}

	// -- Render by type --
	const renderContent = () => {
		const missingUrl = renderError(new Error("No URL resolved"));
		switch (viewerType) {
			case "pdf":
				return (
					<Suspense fallback={renderLoading()}>
						<LazyPdfRenderer
							{...props}
							url={url}
							pdfData={pdfData}
							instanceId={instanceId}
						/>
					</Suspense>
				);
			case "image":
				return url ? (
					<ImageRenderer {...props} url={url} mimeType={mimeType ?? ""} />
				) : (
					missingUrl
				);
			case "text":
				return url ? (
					<TextRenderer
						url={url}
						renderLoading={renderLoading}
						renderError={renderError}
					/>
				) : (
					missingUrl
				);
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
				return renderUnsupported(mimeType);
		}
	};

	return (
		<div className={className} style={style}>
			{renderContent()}
		</div>
	);
};
