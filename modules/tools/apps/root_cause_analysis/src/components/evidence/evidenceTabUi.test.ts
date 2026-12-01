import { describe, expect, it } from 'vitest';

import { resolveEvidenceTabIcon, resolveEvidenceTabUi } from '@/components/evidence/evidenceTabUi';
import { DATA_RETRIEVAL_TAB_KINDS, getEvidenceTabMeta } from '@/services/dataRetrievalTypes';

describe('evidenceTabUi', () => {
  it('resolves a React icon for every tab kind', () => {
    for (const tab of DATA_RETRIEVAL_TAB_KINDS) {
      const ui = resolveEvidenceTabUi(tab);
      expect(ui.label.length).toBeGreaterThan(0);
      expect(ui.emptyLabel.length).toBeGreaterThan(0);
      expect(ui.icon).toBeTruthy();
    }
  });

  it('resolves every icon key used in tab metadata', () => {
    for (const tab of DATA_RETRIEVAL_TAB_KINDS) {
      const { icon: iconKey } = getEvidenceTabMeta(tab);
      expect(resolveEvidenceTabIcon(iconKey)).toBeTruthy();
    }
  });
});
