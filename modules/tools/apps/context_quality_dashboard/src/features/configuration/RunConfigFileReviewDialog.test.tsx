import { render, screen } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { describe, expect, it, vi } from 'vitest';

import { translate } from '../../i18n/messages';

import { RunConfigFileReviewDialog } from './RunConfigFileReviewDialog';

const VALID = {
  ok: true as const,
  models: [
    { model: 'cdf_cdm:CogniteCore:v1', links: ['CogniteAsset.type'] },
  ],
  exclusionRules: [],
};

describe(RunConfigFileReviewDialog.name, () => {
  it('says how many exclusion rules the file adds, and nothing when it adds none', () => {
    const rule = { label: 'a', appliesTo: 'assets', field: 'name', operator: 'isEmpty' as const };
    const { rerender } = render(
      <RunConfigFileReviewDialog
        open
        onOpenChange={vi.fn()}
        result={{ ...VALID, exclusionRules: [rule, { ...rule, label: 'b' }] }}
        t={(key) => translate(key, 'en')}
      />
    );

    expect(screen.getByText('This file adds 2 exclusion rules to the run.')).toBeInTheDocument();

    rerender(<RunConfigFileReviewDialog open onOpenChange={vi.fn()} result={VALID} t={(key) => translate(key, 'en')} />);

    expect(screen.queryByText(/exclusion rules to the run/)).not.toBeInTheDocument();
  });

  it('lists models and links when the configuration is valid', () => {
    render(
      <RunConfigFileReviewDialog
        open
        onOpenChange={vi.fn()}
        result={VALID}
        t={(key) => translate(key, 'en')}
      />
    );

    const model = screen.getByTestId('run-config-model-cdf_cdm:CogniteCore:v1');
    expect(model).toHaveTextContent('type');
  });

  it('closes when the user presses Escape', async () => {
    const user = userEvent.setup();
    const onOpenChange = vi.fn();
    render(
      <RunConfigFileReviewDialog
        open
        onOpenChange={onOpenChange}
        result={VALID}
        t={(key) => translate(key, 'en')}
      />
    );

    await user.keyboard('{Escape}');

    expect(onOpenChange).toHaveBeenCalled();
    expect(onOpenChange.mock.calls[0]?.[0]).toBe(false);
  });
});
