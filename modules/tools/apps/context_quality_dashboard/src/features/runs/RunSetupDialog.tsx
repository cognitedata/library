import { Alert, AlertDescription } from '@cognite/aura/components/alert';
import { Badge } from '@cognite/aura/components/badge';
import { Button } from '@cognite/aura/components/button';
import { CheckboxItem, CheckboxItemControl, CheckboxItemDescription, CheckboxItemLabel } from '@cognite/aura/components/checkbox';
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from '@cognite/aura/components/dialog';
import { RadioGroup, RadioGroupItem, RadioGroupItemControl, RadioGroupItemLabel } from '@cognite/aura/components/radio-group';
import { useId } from 'react';

import { interpolate } from '../../i18n/interpolate';

import { RunCostNotes } from './RunCostNotes';
import type { ChoiceMode } from './runSetupContext';
import { useRunSetupViewModel, type RunSetupViewModel } from './useRunSetupViewModel';

function isMode(value: unknown): value is ChoiceMode {
  return value === 'all' || value === 'some' || value === 'none';
}

/**
 * The one place a run is set up: what it measures (default dimensions, configured links) and which of the file's
 * exclusion rules it uses. Starting it hands the choices to the run launcher. Shows nothing where no run can be started.
 */
export function RunSetupDialog() {
  const vm = useRunSetupViewModel();
  const { t } = vm;
  if (!vm.available) {
    return null;
  }
  return (
    <Dialog open={vm.open} onOpenChange={vm.onOpenChange}>
      <DialogContent
        className="max-h-[90vh] max-w-2xl overflow-y-auto"
        showCloseButton
        closeButtonLabel={t('runSetup.cancel')}
        data-testid="run-setup-dialog"
      >
        <DialogHeader>
          <DialogTitle>{t('runSetup.title')}</DialogTitle>
          <DialogDescription>{t('runSetup.description')}</DialogDescription>
        </DialogHeader>
        <DefaultMetrics vm={vm} />
        <ConfiguredMetrics vm={vm} />
        <ExclusionRules vm={vm} />
        <section className="space-y-1 rounded-md bg-muted p-3 text-sm" data-testid="run-setup-summary">
          <h3 className="font-medium text-foreground">{t('runSetup.summary.title')}</h3>
          {vm.summary.map((sentence, index) => (
            <p key={`${String(index)}-${sentence}`}>{sentence}</p>
          ))}
        </section>
        {vm.blocked !== null ? (
          <Alert variant="warning" data-testid="run-setup-busy">
            <AlertDescription>{t(`run.busy.${vm.blocked}`)}</AlertDescription>
          </Alert>
        ) : null}
        {vm.problems.length > 0 ? (
          <Alert variant="error" data-testid="run-setup-problems">
            <AlertDescription>
              {vm.problems.map((problem, index) => (
                <p key={`${String(index)}-${problem}`}>{problem}</p>
              ))}
            </AlertDescription>
          </Alert>
        ) : null}
        <RunCostNotes t={t} />
        <DialogFooter>
          <Button variant="outline" onClick={() => vm.onOpenChange(false)}>
            {t('runSetup.cancel')}
          </Button>
          <Button onClick={vm.start} disabled={!vm.canStart}>
            {t('runSetup.start')}
          </Button>
        </DialogFooter>
      </DialogContent>
    </Dialog>
  );
}

function ModeRadio({ value, label, disabled = false }: { value: ChoiceMode; label: string; disabled?: boolean }) {
  const labelId = useId();
  return (
    <RadioGroupItem>
      <RadioGroupItemControl value={value} disabled={disabled} aria-labelledby={labelId} />
      <RadioGroupItemLabel id={labelId}>{label}</RadioGroupItemLabel>
    </RadioGroupItem>
  );
}

function Choice({
  value,
  onChange,
  labelKey,
  vm,
  disabledModes = [],
}: {
  value: ChoiceMode;
  onChange: (mode: ChoiceMode) => void;
  labelKey: 'default' | 'configured';
  vm: RunSetupViewModel;
  disabledModes?: readonly ChoiceMode[];
}) {
  const { t } = vm;
  return (
    <RadioGroup
      value={value}
      onValueChange={(next) => {
        if (isMode(next)) {
          onChange(next);
        }
      }}
      orientation="horizontal"
    >
      {(['all', 'some', 'none'] as const).map((mode) => (
        <ModeRadio
          key={mode}
          value={mode}
          label={t(`runSetup.${labelKey}.${mode}`)}
          disabled={disabledModes.includes(mode)}
        />
      ))}
    </RadioGroup>
  );
}

function Pick({
  label,
  description,
  checked,
  onToggle,
  testId,
}: {
  label: string;
  description?: string;
  checked: boolean;
  onToggle: () => void;
  testId?: string;
}) {
  const labelId = useId();
  return (
    <CheckboxItem className="max-w-none w-full min-h-0 items-center gap-2 py-0.5" data-testid={testId}>
      <CheckboxItemControl checked={checked} onCheckedChange={onToggle} aria-labelledby={labelId} />
      <CheckboxItemLabel id={labelId}>{label}</CheckboxItemLabel>
      {description === undefined ? null : <CheckboxItemDescription>{description}</CheckboxItemDescription>}
    </CheckboxItem>
  );
}

function DefaultMetrics({ vm }: { vm: RunSetupViewModel }) {
  const { t } = vm;
  return (
    <section className="space-y-2" data-testid="run-setup-default">
      <h3 className="text-sm font-medium text-foreground">{t('runSetup.default.title')}</h3>
      <Choice value={vm.dimensionMode} onChange={vm.setDimensionMode} labelKey="default" vm={vm} />
      {vm.dimensionMode === 'some' ? (
        <div className="grid grid-cols-2 gap-x-4">
          {vm.dimensionIds.map((id) => (
            <Pick
              key={id}
              label={t(`dimension.${id}`)}
              checked={vm.isDimensionSelected(id)}
              onToggle={() => vm.toggleDimension(id)}
            />
          ))}
        </div>
      ) : null}
    </section>
  );
}

function ConfiguredMetrics({ vm }: { vm: RunSetupViewModel }) {
  const { t } = vm;
  const usable = vm.fileState === 'valid' && vm.fileLinks.length > 0;
  return (
    <section className="space-y-2" data-testid="run-setup-configured">
      <h3 className="text-sm font-medium text-foreground">{t('runSetup.configured.title')}</h3>
      {vm.fileState === 'valid' ? (
        <p className="text-xs text-muted-foreground">
          {interpolate(t('runSetup.configured.file'), { name: vm.fileName ?? '', count: String(vm.fileLinks.length) })}
        </p>
      ) : (
        <p className="text-xs text-muted-foreground" data-testid="run-setup-no-file">
          {t(vm.fileState === 'invalid' ? 'runSetup.configured.invalidFile' : 'runSetup.configured.noFile')}
        </p>
      )}
      <Choice
        value={vm.configuredMode}
        onChange={vm.setConfiguredMode}
        labelKey="configured"
        vm={vm}
        disabledModes={usable ? [] : ['all', 'some']}
      />
      {vm.configuredMode === 'some' ? (
        <div className="space-y-0.5">
          {vm.fileLinks.map((link) => (
            <Pick
              key={`${link.model}/${link.link}`}
              label={link.link}
              description={link.model}
              checked={vm.isLinkSelected(link)}
              onToggle={() => vm.toggleLink(link)}
            />
          ))}
        </div>
      ) : null}
      {vm.comparison === null ? null : (
        <p className="text-xs text-muted-foreground" data-testid="run-setup-compare">
          {interpolate(t('runSetup.configured.compare'), {
            added: String(vm.comparison.added),
            notInFile: String(vm.comparison.notInFile),
          })}
        </p>
      )}
    </section>
  );
}

function ExclusionRules({ vm }: { vm: RunSetupViewModel }) {
  const { t } = vm;
  return (
    <section className="space-y-2" data-testid="run-setup-rules">
      <h3 className="text-sm font-medium text-foreground">{t('runSetup.rules.title')}</h3>
      <p className="text-xs text-muted-foreground">{t('runSetup.rules.deployment')}</p>
      {vm.deploymentRules > 0 ? (
        <p className="text-xs text-muted-foreground">
          {interpolate(t('runSetup.rules.deploymentCount'), { count: String(vm.deploymentRules) })}
        </p>
      ) : null}
      {vm.rules.length === 0 ? null : (
        <div className="space-y-0.5">
          {vm.rules.map((rule) => (
            <div key={rule.label} className="flex items-center gap-2" data-testid={`run-setup-rule-${rule.label}`}>
              <Pick
                label={rule.label}
                description={rule.appliesTo}
                checked={rule.ticked}
                onToggle={() => vm.toggleRule(rule.label)}
              />
              {rule.used ? null : <Badge variant="secondary">{t('runSetup.rules.notUsed')}</Badge>}
            </div>
          ))}
        </div>
      )}
    </section>
  );
}
