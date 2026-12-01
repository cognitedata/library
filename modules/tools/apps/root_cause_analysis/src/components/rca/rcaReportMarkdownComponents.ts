import type { Components } from 'streamdown';

import { SourceRefLink } from '@/components/rca/SourceRefLink';

/** Streamdown component map — use inside `ValidSourceRefsProvider`. */
export const RCA_REPORT_MARKDOWN_COMPONENTS = {
  a: SourceRefLink,
} as Components;
