import { render, screen } from '@testing-library/react';
import { describe, expect, it } from 'vitest';

import { InvestigationStartingPointSummary } from './InvestigationStartingPointSummary';

describe(InvestigationStartingPointSummary.name, () => {
  it('shows asset, notification, and problem description when provided', () => {
    render(
      <InvestigationStartingPointSummary
        asset={{
          space: 'cdf_cdm',
          externalId: 'pump-001',
          name: 'Feed Pump',
        }}
        problemDescription="High vibration on bearing"
        notification={{
          space: 'ops',
          externalId: 'notif-001',
          title: 'Vibration alarm',
          description: 'Exceeded threshold',
        }}
      />,
    );

    expect(screen.getByText('Feed Pump')).toBeInTheDocument();
    expect(screen.getByText('pump-001')).toBeInTheDocument();
    expect(screen.getByText('Feed Pump').closest('[class*="h-auto"]')?.querySelector('svg')).toBeInTheDocument();
    expect(screen.getByText('Vibration alarm')).toBeInTheDocument();
    expect(screen.getByText('notif-001')).toBeInTheDocument();
    expect(screen.getByText(/High vibration on bearing/)).toBeInTheDocument();
    expect(screen.getByText('Problem description')).toBeInTheDocument();
  });

  it('lays out notification and asset side by side in full-width mode', () => {
    render(
      <InvestigationStartingPointSummary
        chipLayout="full-width"
        includeProblemDescription={false}
        asset={{
          space: 'cdf_cdm',
          externalId: 'pump-001',
          name: 'Feed Pump',
        }}
        problemDescription="High vibration"
        notification={{
          space: 'ops',
          externalId: 'notif-001',
          title: 'Vibration alarm',
          description: 'Exceeded threshold',
        }}
      />,
    );

    const grid = screen.getByTestId('starting-point-selection-grid');
    expect(grid).toHaveClass('sm:grid-cols-2');
    expect(grid.children).toHaveLength(2);
  });

  it('keeps asset full width in full-width mode when notification is absent', () => {
    render(
      <InvestigationStartingPointSummary
        chipLayout="full-width"
        includeProblemDescription={false}
        asset={{
          space: 'cdf_cdm',
          externalId: 'pump-001',
          name: 'Feed Pump',
        }}
        problemDescription="High vibration"
      />,
    );

    const grid = screen.getByTestId('starting-point-selection-grid');
    expect(grid).toHaveClass('grid-cols-1');
    expect(grid).not.toHaveClass('sm:grid-cols-2');
    expect(grid.children).toHaveLength(1);
  });

  it('renders full-width asset chip with description and external id', () => {
    render(
      <InvestigationStartingPointSummary
        chipLayout="full-width"
        asset={{
          space: 'cdf_cdm',
          externalId: 'pump-001',
          name: 'G2528',
          description: 'PUMP, PRETREATER CHARGE',
        }}
        problemDescription=""
      />,
    );

    const chip = screen.getByText('G2528').closest('.flex.w-full');
    expect(chip).toBeInTheDocument();
    expect(screen.getByText('PUMP, PRETREATER CHARGE')).toBeInTheDocument();
    expect(screen.getByText('pump-001')).toHaveClass('font-mono');
  });

  it('omits notification and problem sections when absent', () => {
    render(
      <InvestigationStartingPointSummary
        asset={{
          space: 'cdf_cdm',
          externalId: 'pump-001',
          name: 'Feed Pump',
        }}
        problemDescription="   "
      />,
    );

    expect(screen.getByText('Feed Pump')).toBeInTheDocument();
    expect(screen.queryByText('Problem description')).not.toBeInTheDocument();
  });

  it('can omit the problem description panel', () => {
    render(
      <InvestigationStartingPointSummary
        includeProblemDescription={false}
        asset={{
          space: 'cdf_cdm',
          externalId: 'pump-001',
          name: 'Feed Pump',
        }}
        problemDescription="High vibration on bearing"
      />,
    );

    expect(screen.getByText('Feed Pump')).toBeInTheDocument();
    expect(screen.queryByText('Problem description')).not.toBeInTheDocument();
    expect(screen.queryByText(/High vibration on bearing/)).not.toBeInTheDocument();
  });
});
