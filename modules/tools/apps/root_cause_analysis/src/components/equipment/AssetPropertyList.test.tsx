import { render, screen } from '@testing-library/react';
import { describe, expect, it } from 'vitest';

import { AssetPropertyList } from './AssetPropertyList';

import type { ResolvedAsset } from '@/types/asset';

const baseAsset: ResolvedAsset = {
  space: 'cdf_cdm',
  externalId: 'pump-001',
  name: 'Feed Pump',
  description: 'Centrifugal pump',
  properties: {
    name: 'Feed Pump',
    description: 'Centrifugal pump',
    serialNumber: 'SN-42',
    manufacturer: 'ACME',
    path: [{ externalId: 'root' }],
  },
};

describe(AssetPropertyList.name, () => {
  it('shows asset properties using the asset preview whitelist', () => {
    render(<AssetPropertyList asset={baseAsset} />);

    expect(screen.getByRole('heading', { name: 'Asset properties' })).toBeInTheDocument();
    expect(screen.getByText('serialNumber')).toBeInTheDocument();
    expect(screen.getByText('SN-42')).toBeInTheDocument();
    expect(screen.queryByText('path')).not.toBeInTheDocument();
  });

  it('shows equipment properties when instanceType is equipment', () => {
    render(<AssetPropertyList asset={baseAsset} instanceType="equipment" />);

    expect(screen.getByRole('heading', { name: 'Equipment properties' })).toBeInTheDocument();
    expect(screen.getByText('manufacturer')).toBeInTheDocument();
    expect(screen.getByText('ACME')).toBeInTheDocument();
  });

  it('shows an empty-state message when no additional properties remain', () => {
    const asset: ResolvedAsset = {
      ...baseAsset,
      properties: {
        name: 'Feed Pump',
        description: 'Centrifugal pump',
      },
    };

    render(<AssetPropertyList asset={asset} instanceType="equipment" />);

    expect(
      screen.getByText('No additional properties available for this equipment.'),
    ).toBeInTheDocument();
  });

  it('hides the heading when showHeading is false', () => {
    const { container } = render(<AssetPropertyList asset={baseAsset} showHeading={false} />);

    expect(screen.queryByRole('heading')).not.toBeInTheDocument();
    expect(screen.getByText('serialNumber')).toBeInTheDocument();
    expect(container.querySelector('section')).not.toHaveClass('border');
  });

  it('uses a generic empty state when showHeading is false', () => {
    render(
      <AssetPropertyList
        asset={{
          ...baseAsset,
          properties: { name: 'Feed Pump', description: 'Centrifugal pump' },
        }}
        showHeading={false}
      />,
    );

    expect(screen.getByText('No additional properties available.')).toBeInTheDocument();
  });

  it('omits the bordered container when bordered is false', () => {
    const { container } = render(
      <AssetPropertyList asset={baseAsset} showHeading={false} bordered={false} />,
    );

    const section = container.querySelector('section');
    expect(section).toBeInTheDocument();
    expect(section).not.toHaveClass('border');
    expect(screen.getByText('serialNumber')).toBeInTheDocument();
  });
});
