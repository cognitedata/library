/** Drawing wrapper Groups are `drawings-<fileId>` (see src/ornate/drawing-wrapper.ts). */
const WRAPPER_PREFIX = "drawings-";

export const isDrawingWrapperId = (id: string): boolean => id.startsWith(WRAPPER_PREFIX);
