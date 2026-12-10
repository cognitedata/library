import { render, screen, waitFor, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { useEffect } from 'react';
import { beforeEach, describe, expect, it, vi } from 'vitest';

import { LanguageProvider } from '../../i18n/LanguageProvider';
import type { ExclusionRuleDto, ExclusionRulesDto, RunExclusionRule } from '../../types';
import type { RunConfigResult } from '../configuration/runConfigFile';

import type { RunLauncher } from './runLauncherContext';
import type { RunSetup, SetupFile } from './runSetup';
import { useRunSetupState, type SetupPreset } from './runSetupContext';
import { RunSetupDialog } from './RunSetupDialog';
import { RunSetupProvider } from './RunSetupProvider';
import { RunSetupViewModelContext } from './useRunSetupViewModel';

const OWNER = { model: 'sp:Plant:v1', link: 'Pump.owner' };
const SITE = { model: 'sp:Plant:v1', link: 'Pump.site' };
const TEST_ASSETS: RunExclusionRule = { label: 'Test assets', appliesTo: 'assets', field: 'name', operator: 'startsWith', value: 'TEST_' };
const SPARE_PUMPS: RunExclusionRule = { label: 'Spare pumps', appliesTo: 'Pump', field: 'name', operator: 'startsWith', value: 'SPARE_' };

const FILE: SetupFile = {
  models: [{ model: 'sp:Plant:v1', links: ['Pump.owner', 'Pump.site'] }],
  exclusionRules: [TEST_ASSETS, SPARE_PUMPS],
};

describe(RunSetupDialog.name, () => {
  beforeEach(() => {
    localStorage.setItem('context-quality-dashboard.language', 'en');
  });

  it('opens with every default dimension and no configured metrics, and says what the run does', () => {
    renderDialog({ file: null });

    expect(screen.getByRole('radio', { name: 'All dimensions' })).toBeChecked();
    expect(screen.getByTestId('run-setup-summary')).toHaveTextContent('It measures all default dimensions.');
    expect(screen.getByTestId('run-setup-summary')).toHaveTextContent(
      'It does not measure the configured metrics; they keep their last numbers.'
    );
    expect(screen.getByTestId('run-setup-summary')).toHaveTextContent("It uses the deployment's rules only.");
  });

  it('starts the run with the setup, and closes', async () => {
    const user = userEvent.setup();
    const { launcher } = renderDialog({ file: null });

    await user.click(screen.getByRole('button', { name: 'Start run' }));

    expect(launcher.startSetup).toHaveBeenCalledWith(
      { dimensions: { kind: 'all' }, configured: { kind: 'none' }, ruleLabels: [] } satisfies RunSetup,
      null
    );
    await waitFor(() => expect(screen.queryByTestId('run-setup-dialog')).toBeNull());
  });

  it('cannot start a run that measures nothing, and says so', async () => {
    const user = userEvent.setup();
    const { launcher } = renderDialog({ file: null });

    await user.click(within(defaultMetrics()).getByRole('radio', { name: 'None' }));

    expect(screen.getByRole('button', { name: 'Start run' })).toBeDisabled();
    expect(screen.getByTestId('run-setup-problems')).toHaveTextContent('Choose something to measure.');
    expect(launcher.startSetup).not.toHaveBeenCalled();
  });

  it('measures only the dimensions that are chosen', async () => {
    const user = userEvent.setup();
    const { launcher } = renderDialog({ file: null });

    await user.click(within(defaultMetrics()).getByRole('radio', { name: 'Choose dimensions' }));
    await user.click(screen.getByRole('checkbox', { name: 'Files' }));
    await user.click(screen.getByRole('button', { name: 'Start run' }));

    expect(launcher.startSetup).toHaveBeenCalledWith(
      { dimensions: { kind: 'some', ids: ['files'] }, configured: { kind: 'none' }, ruleLabels: [] },
      null
    );
  });

  it('says how many of the deployment\'s rules the latest run applied', () => {
    renderDialog({ file: null, rules: rulesDto([dtoRule('A', 'deployment'), dtoRule('B', 'deployment'), dtoRule('F', 'file')]) });

    expect(screen.getByTestId('run-setup-rules')).toHaveTextContent('The latest run applied 2 rules from the deployment.');
  });

  it('does not count deployment rules when the latest run applied none', () => {
    renderDialog({ file: null, rules: rulesDto([dtoRule('F', 'file')]) });

    expect(screen.getByTestId('run-setup-rules')).not.toHaveTextContent('The latest run applied');
  });

  it('keeps the configured metrics off, and says why, when there is no file', () => {
    renderDialog({ file: null });

    expect(within(configuredMetrics()).getByRole('radio', { name: 'All links' })).toHaveAttribute('aria-disabled', 'true');
    expect(screen.getByTestId('run-setup-no-file')).toHaveTextContent('There is no config file.');
  });

  it('measures every link of the file and uses all its rules unless one is unticked', async () => {
    const user = userEvent.setup();
    const { launcher } = renderDialog({ file: FILE });

    await user.click(within(configuredMetrics()).getByRole('radio', { name: 'All links' }));
    await user.click(screen.getByRole('checkbox', { name: /Spare pumps/ }));
    await user.click(screen.getByRole('button', { name: 'Start run' }));

    expect(launcher.startSetup).toHaveBeenCalledWith(
      { dimensions: { kind: 'all' }, configured: { kind: 'all' }, ruleLabels: ['Test assets'] },
      FILE
    );
  });

  it('measures only the links that are chosen', async () => {
    const user = userEvent.setup();
    const { launcher } = renderDialog({ file: FILE });

    await user.click(within(configuredMetrics()).getByRole('radio', { name: 'Choose links' }));
    await user.click(screen.getByRole('checkbox', { name: 'Pump.site' }));
    await user.click(screen.getByRole('button', { name: 'Start run' }));

    expect(launcher.startSetup).toHaveBeenCalledWith(
      expect.objectContaining({ configured: { kind: 'some', links: [SITE] } }),
      FILE
    );
  });

  it('measures chosen dimensions and chosen links in one run', async () => {
    const user = userEvent.setup();
    const { launcher } = renderDialog({ file: FILE });

    await user.click(within(defaultMetrics()).getByRole('radio', { name: 'Choose dimensions' }));
    await user.click(screen.getByRole('checkbox', { name: 'Files' }));
    await user.click(screen.getByRole('checkbox', { name: 'Maintenance Workflow' }));
    await user.click(within(configuredMetrics()).getByRole('radio', { name: 'Choose links' }));
    await user.click(screen.getByRole('checkbox', { name: 'Pump.owner' }));
    await user.click(screen.getByRole('button', { name: 'Start run' }));

    expect(launcher.startSetup).toHaveBeenCalledWith(
      {
        dimensions: { kind: 'some', ids: ['maintenance', 'files'] },
        configured: { kind: 'some', links: [OWNER] },
        ruleLabels: ['Test assets', 'Spare pumps'],
      },
      FILE
    );
  });

  it('says what a run costs before it is started', () => {
    renderDialog({ file: null });

    expect(screen.getByText('Before you start')).toBeInTheDocument();
    expect(screen.getByText('Once started, the run cannot be cancelled from here.')).toBeInTheDocument();
  });

  it('marks a rule that has nothing to act on in this run', async () => {
    const user = userEvent.setup();
    renderDialog({ file: FILE });

    expect(rule('Spare pumps')).toHaveTextContent('Not used in this run');
    expect(rule('Test assets')).not.toHaveTextContent('Not used in this run');

    await user.click(within(configuredMetrics()).getByRole('radio', { name: 'All links' }));

    expect(rule('Spare pumps')).not.toHaveTextContent('Not used in this run');
  });

  it('compares the links of the file with the links that are on the dashboard now', async () => {
    const user = userEvent.setup();
    renderDialog({ file: FILE, currentLinks: [OWNER, { model: 'sp:Plant:v1', link: 'Valve.line' }] });

    await user.click(within(configuredMetrics()).getByRole('radio', { name: 'All links' }));

    expect(screen.getByTestId('run-setup-compare')).toHaveTextContent('1 new, 1 not in this file');
  });

  it('says every link of the file is new when no configured link has been measured yet', async () => {
    const user = userEvent.setup();
    renderDialog({ file: FILE, currentLinks: [] });

    await user.click(within(configuredMetrics()).getByRole('radio', { name: 'All links' }));

    expect(screen.getByTestId('run-setup-compare')).toHaveTextContent('2 new, 0 not in this file');
  });

  it('says nothing about the links while the current ones are not known', async () => {
    const user = userEvent.setup();
    renderDialog({ file: FILE, currentLinks: null });

    await user.click(within(configuredMetrics()).getByRole('radio', { name: 'All links' }));

    expect(screen.queryByTestId('run-setup-compare')).toBeNull();
  });

  it('says nothing about the links when they are the same as the current ones', async () => {
    const user = userEvent.setup();
    renderDialog({ file: FILE, currentLinks: [OWNER, SITE] });

    await user.click(within(configuredMetrics()).getByRole('radio', { name: 'All links' }));

    expect(screen.queryByTestId('run-setup-compare')).toBeNull();
  });

  it('does not start a run while another one is going on, and says why', () => {
    const { launcher } = renderDialog({ file: null, launcher: { busy: true, otherRunInProgress: true } });

    expect(screen.getByRole('button', { name: 'Start run' })).toBeDisabled();
    expect(screen.getByTestId('run-setup-busy')).toHaveTextContent('may be the scheduled one');
    expect(launcher.startSetup).not.toHaveBeenCalled();
  });

  it('opens with the choices it was asked for', () => {
    renderDialog({ file: FILE, preset: { dimensions: { kind: 'some', ids: ['files'] }, configured: { kind: 'all' } } });

    expect(within(defaultMetrics()).getByRole('radio', { name: 'Choose dimensions' })).toBeChecked();
    expect(screen.getByRole('checkbox', { name: 'Files' })).toBeChecked();
    expect(screen.getByRole('checkbox', { name: 'Maintenance Workflow' })).not.toBeChecked();
    expect(within(configuredMetrics()).getByRole('radio', { name: 'All links' })).toBeChecked();
  });

  it('shows nothing where no run can be started', () => {
    renderDialog({ file: null, launcher: null });

    expect(screen.queryByTestId('run-setup-dialog')).toBeNull();
  });
});

type Options = {
  file: SetupFile | null;
  currentLinks?: readonly { model: string; link: string }[] | null;
  launcher?: Partial<RunLauncher> | null;
  preset?: SetupPreset;
  rules?: ExclusionRulesDto;
};

function renderDialog({ file, currentLinks = [], launcher: given = {}, preset, rules }: Options) {
  const launcher: RunLauncher = {
    phase: 'idle',
    request: null,
    startError: null,
    otherRunInProgress: false,
    busy: false,
    start: vi.fn(),
    startSetup: vi.fn(),
    ...given,
  };
  const result: RunConfigResult | null =
    file === null ? null : { ok: true, models: [...file.models], exclusionRules: [...file.exclusionRules] };
  const deps = {
    useRunConfigFile: () => ({ fileName: file === null ? null : 'config.yaml', result }),
    useRunLauncher: () => (given === null ? null : launcher),
    useCurrentLinks: () => currentLinks,
    useRules: () => rules,
  };
  render(
    <LanguageProvider>
      <RunSetupProvider>
        <RunSetupViewModelContext.Provider value={deps}>
          <OpenOnMount preset={preset} />
          <RunSetupDialog />
        </RunSetupViewModelContext.Provider>
      </RunSetupProvider>
    </LanguageProvider>
  );
  return { launcher };
}

function OpenOnMount({ preset }: { preset: SetupPreset | undefined }) {
  const { openSetup } = useRunSetupState();
  useEffect(() => {
    openSetup(preset);
  }, [openSetup, preset]);
  return null;
}

function dtoRule(label: string, source: ExclusionRuleDto['source']): ExclusionRuleDto {
  return {
    label,
    appliesTo: 'assets',
    field: 'name',
    operator: 'startsWith',
    value: 'TEST_',
    status: 'applied',
    reason: null,
    source,
    excluded: 1,
    matchedNothing: false,
  };
}

function rulesDto(rules: ExclusionRuleDto[]): ExclusionRulesDto {
  return { differs: false, groups: [{ dimensionIds: ['files'], configured: false, rules }] };
}

function defaultMetrics(): HTMLElement {
  return screen.getByTestId('run-setup-default');
}

function configuredMetrics(): HTMLElement {
  return screen.getByTestId('run-setup-configured');
}

function rule(label: string): HTMLElement {
  return screen.getByTestId(`run-setup-rule-${label}`);
}
