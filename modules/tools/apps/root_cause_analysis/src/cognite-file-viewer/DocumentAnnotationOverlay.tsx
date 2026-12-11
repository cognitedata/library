import type React from "react";
import { useState } from "react";

import { getAnnotationColor } from "./annotationColors";
import type { AnnotationResourceType, DocumentAnnotation } from "./types";

export interface DocumentAnnotationOverlayProps {
	/** Annotations to render (coordinates are normalised 0-1) */
	annotations: DocumentAnnotation[];
	/** Rendered page width in CSS pixels */
	containerWidth: number;
	/** Rendered page height in CSS pixels */
	containerHeight: number;
}

function getStyle(resourceType: AnnotationResourceType, isHovered: boolean) {
	const colors = getAnnotationColor(resourceType);
	return {
		stroke: colors.stroke,
		fill: isHovered ? colors.hoverFill : "transparent",
		strokeWidth: isHovered ? 2 : 1.5,
	};
}

export const DocumentAnnotationOverlay: React.FC<
	DocumentAnnotationOverlayProps
> = ({ annotations, containerWidth, containerHeight }) => {
	const [hoveredId, setHoveredId] = useState<string | null>(null);

	if (
		annotations.length === 0 ||
		containerWidth === 0 ||
		containerHeight === 0
	) {
		return null;
	}

	return (
		<div
			style={{
				position: "absolute",
				top: 0,
				left: 0,
				width: "100%",
				height: "100%",
				pointerEvents: "none",
				overflow: "visible",
				zIndex: 10,
			}}
		>
			{annotations.map((annotation) => {
				const isHovered = hoveredId === annotation.id;
				const style = getStyle(annotation.resourceType, isHovered);
				const activate = () => setHoveredId(annotation.id);
				const deactivate = () => setHoveredId(null);

				return (
					<button
						key={annotation.id}
						type="button"
						aria-label={
							annotation.text || `${annotation.resourceType} annotation`
						}
						title={annotation.text}
						style={{
							position: "absolute",
							left: annotation.x * containerWidth,
							top: annotation.y * containerHeight,
							width: annotation.width * containerWidth,
							height: annotation.height * containerHeight,
							boxSizing: "border-box",
							padding: 0,
							background: style.fill,
							border: `${style.strokeWidth}px solid ${style.stroke}`,
							borderRadius: 1,
							pointerEvents: "auto",
							cursor: "pointer",
						}}
						onMouseEnter={activate}
						onMouseLeave={deactivate}
						onFocus={activate}
						onBlur={deactivate}
					/>
				);
			})}
		</div>
	);
};
