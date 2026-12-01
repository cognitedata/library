import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { render, screen } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { describe, expect, it, vi } from 'vitest';

import { NavigationProvider } from '@/contexts/NavigationProvider';
import { useAssetDetails } from '@/hooks/useAssetDetails';
import { useInvestigationSessionKey } from '@/hooks/useInvestigationSessionKey';
import { useNavigation } from '@/hooks/useNavigation';
import { EquipmentOverview } from '@/pages/EquipmentOverview';

import '@/test/mockStreamingText';

vi.mock('@/hooks/useAssetDetails');
vi.mock('@/hooks/useNavigation');
vi.mock('@/hooks/useInvestigationSessionKey');

const mockUseAssetDetails = vi.mocked(useAssetDetails);
const mockUseNavigation = vi.mocked(useNavigation);
const mockUseInvestigationSessionKey = vi.mocked(useInvestigationSessionKey);

function renderPage() {
  const queryClient = new QueryClient({
    defaultOptions: { queries: { retry: false } },
  });

  return render(
    <QueryClientProvider client={queryClient}>
      <NavigationProvider>
        <EquipmentOverview />
      </NavigationProvider>
    </QueryClientProvider>,
  );
}

describe('EquipmentOverview', () => {
  it('prompts to return home when no investigation is active', () => {
    mockUseNavigation.mockReturnValue({
      activeFlow: null,
      selectedAsset: null,
      problemDescription: '',
      currentPage: 'equipment-overview',
      navigate: vi.fn(),
      resetFlow: vi.fn(),
      startInvestigationFlow: vi.fn(),
    } as never);
    mockUseInvestigationSessionKey.mockReturnValue(null);

    mockUseAssetDetails.mockReturnValue({
      data: undefined,
      isLoading: false,
      error: null,
      refetch: vi.fn(),
      isFetching: false,
    } as never);

    renderPage();

    expect(screen.getByText(/no active investigation/i)).toBeInTheDocument();
  });

  it('renders full-width starting point chips without repeating the page title', () => {
    mockUseNavigation.mockReturnValue({
      activeFlow: 'investigation',
      startingPoint: {
        asset: {
          space: 'cdf_cdm',
          externalId: 'pump-001',
          name: 'Feed Pump',
          description: 'Centrifugal pump',
        },
        problemDescription: 'High vibration',
      },
      selectedAsset: {
        space: 'cdf_cdm',
        externalId: 'pump-001',
        name: 'Feed Pump',
        description: 'Centrifugal pump',
      },
      problemDescription: 'High vibration',
      currentPage: 'equipment-overview',
      navigate: vi.fn(),
      resetFlow: vi.fn(),
      startInvestigationFlow: vi.fn(),
      beginDataRetrieval: vi.fn(),
      fetchStoredSession: vi.fn(async () => null),
      investigationEvidenceCache: {},
      rcaCache: {},
      activeSessionKey: 'cdf_cdm:pump-001|id:abc',
    } as never);
    mockUseInvestigationSessionKey.mockReturnValue(null);

    mockUseAssetDetails.mockReturnValue({
      data: {
        space: 'cdf_cdm',
        externalId: 'pump-001',
        name: 'Feed Pump',
        description: 'Centrifugal pump',
        properties: { equipClass: 'Pump', tag: 'P-101' },
      },
      isLoading: false,
      error: null,
      refetch: vi.fn(),
      isFetching: false,
    } as never);

    renderPage();

    expect(screen.queryByRole('heading', { name: 'Equipment overview' })).not.toBeInTheDocument();
    expect(screen.getByText('ISO 14224 equipment class')).toBeInTheDocument();
    expect(screen.getByText('Common failure modes')).toBeInTheDocument();
    expect(screen.getByRole('button', { name: 'Start data retrieval' })).toBeInTheDocument();
    expect(screen.queryByRole('heading', { name: 'Starting point' })).not.toBeInTheDocument();
    expect(screen.getByRole('button', { name: 'Edit starting point' })).toBeInTheDocument();
    expect(screen.getByText('Feed Pump')).toBeInTheDocument();
    expect(screen.getByText('pump-001')).toBeInTheDocument();
    expect(screen.getByText('Feed Pump').closest('.flex.w-full')).toBeInTheDocument();
    expect(screen.getByText(/High vibration/)).toBeInTheDocument();
    expect(screen.getByText('Problem description')).toBeInTheDocument();
    expect(screen.getByText('tag')).toBeInTheDocument();
    expect(screen.getByTestId('equipment-overview-scroll-region')).toHaveClass('overflow-y-auto');
  });

  it('shows notification chip when starting point includes a notification', () => {
    mockUseNavigation.mockReturnValue({
      activeFlow: 'investigation',
      startingPoint: {
        asset: {
          space: 'cdf_cdm',
          externalId: 'pump-001',
          name: 'Feed Pump',
        },
        problemDescription: 'High vibration',
        notification: {
          space: 'ops',
          externalId: 'notif-001',
          title: 'Vibration alarm',
          description: 'Exceeded threshold',
        },
      },
      selectedAsset: {
        space: 'cdf_cdm',
        externalId: 'pump-001',
        name: 'Feed Pump',
      },
      problemDescription: 'High vibration',
      currentPage: 'equipment-overview',
      navigate: vi.fn(),
      resetFlow: vi.fn(),
      startInvestigationFlow: vi.fn(),
      beginDataRetrieval: vi.fn(),
      fetchStoredSession: vi.fn(async () => null),
      investigationEvidenceCache: {},
      rcaCache: {},
      activeSessionKey: 'cdf_cdm:pump-001|id:abc',
    } as never);
    mockUseInvestigationSessionKey.mockReturnValue(null);

    mockUseAssetDetails.mockReturnValue({
      data: {
        space: 'cdf_cdm',
        externalId: 'pump-001',
        name: 'Feed Pump',
        description: '',
        properties: {},
      },
      isLoading: false,
      error: null,
      refetch: vi.fn(),
      isFetching: false,
    } as never);

    renderPage();

    expect(screen.getByText('Vibration alarm')).toBeInTheDocument();
    expect(screen.getByText('notif-001')).toBeInTheDocument();
    expect(screen.getByText(/High vibration/)).toBeInTheDocument();
    expect(screen.getByText('Problem description')).toBeInTheDocument();
  });

  it('opens edit dialog when change equipment is clicked without saved progress', async () => {
    const updateStartingPoint = vi.fn(async () => undefined);

    mockUseNavigation.mockReturnValue({
      activeFlow: 'investigation',
      startingPoint: {
        asset: {
          space: 'cdf_cdm',
          externalId: 'pump-001',
          name: 'Feed Pump',
        },
        problemDescription: 'Leak',
      },
      selectedAsset: {
        space: 'cdf_cdm',
        externalId: 'pump-001',
        name: 'Feed Pump',
      },
      problemDescription: 'Leak',
      currentPage: 'equipment-overview',
      navigate: vi.fn(),
      resetFlow: vi.fn(),
      updateStartingPoint,
      startInvestigationFlow: vi.fn(),
      beginDataRetrieval: vi.fn(),
      fetchStoredSession: vi.fn(async () => null),
      investigationEvidenceCache: {},
      rcaCache: {},
      activeSessionKey: 'cdf_cdm:pump-001|id:abc',
    } as never);
    mockUseInvestigationSessionKey.mockReturnValue(null);

    mockUseAssetDetails.mockReturnValue({
      data: {
        space: 'cdf_cdm',
        externalId: 'pump-001',
        name: 'Feed Pump',
        description: '',
        properties: {},
      },
      isLoading: false,
      error: null,
      refetch: vi.fn(),
      isFetching: false,
    } as never);

    renderPage();

    await userEvent.click(screen.getByRole('button', { name: 'Edit starting point' }));
    const dialog = screen.getByRole('dialog');
    expect(dialog).toBeInTheDocument();
    expect(screen.getByLabelText('Problem description')).toHaveValue('Leak');
    expect(dialog).toHaveTextContent('Feed Pump');
    expect(updateStartingPoint).not.toHaveBeenCalled();
  });

  it('asks for confirmation before editing when investigation progress exists', async () => {
    const updateStartingPoint = vi.fn(async () => undefined);
    const sessionKey = 'cdf_cdm:pump-001|id:abc';

    mockUseNavigation.mockReturnValue({
      activeFlow: 'investigation',
      startingPoint: {
        asset: {
          space: 'cdf_cdm',
          externalId: 'pump-001',
          name: 'Feed Pump',
        },
        problemDescription: 'Leak',
      },
      selectedAsset: {
        space: 'cdf_cdm',
        externalId: 'pump-001',
        name: 'Feed Pump',
      },
      problemDescription: 'Leak',
      currentPage: 'equipment-overview',
      navigate: vi.fn(),
      resetFlow: vi.fn(),
      updateStartingPoint,
      startInvestigationFlow: vi.fn(),
      beginDataRetrieval: vi.fn(),
      fetchStoredSession: vi.fn(async () => null),
      investigationEvidenceCache: { [sessionKey]: { files: [], timeseries: [], workOrders: [] } },
      rcaCache: {},
      activeSessionKey: sessionKey,
    } as never);
    mockUseInvestigationSessionKey.mockReturnValue(sessionKey);

    mockUseAssetDetails.mockReturnValue({
      data: {
        space: 'cdf_cdm',
        externalId: 'pump-001',
        name: 'Feed Pump',
        description: '',
        properties: {},
      },
      isLoading: false,
      error: null,
      refetch: vi.fn(),
      isFetching: false,
    } as never);

    renderPage();

    await userEvent.click(screen.getByRole('button', { name: 'Edit starting point' }));
    expect(updateStartingPoint).not.toHaveBeenCalled();
    expect(screen.getByRole('dialog')).toBeInTheDocument();
    expect(screen.getByText(/saved evidence or analysis/i)).toBeInTheDocument();

    await userEvent.click(screen.getByRole('button', { name: 'Continue' }));
    expect(screen.getByLabelText('Problem description')).toHaveValue('Leak');
    expect(updateStartingPoint).not.toHaveBeenCalled();
  });

  it('prompts to return to intake when no asset is selected', async () => {
    const navigate = vi.fn();
    mockUseNavigation.mockReturnValue({
      activeFlow: 'investigation',
      selectedAsset: null,
      problemDescription: '',
      currentPage: 'equipment-overview',
      navigate,
      resetFlow: vi.fn(),
      startInvestigationFlow: vi.fn(),
    } as never);
    mockUseInvestigationSessionKey.mockReturnValue(null);
    mockUseAssetDetails.mockReturnValue({
      data: undefined,
      isLoading: false,
      error: null,
      refetch: vi.fn(),
      isFetching: false,
    } as never);

    renderPage();

    expect(screen.getByText(/no asset selected/i)).toBeInTheDocument();
    await userEvent.click(screen.getByRole('button', { name: /back to intake/i }));
    expect(navigate).toHaveBeenCalledWith('incident');
  });

  it('shows loading state while asset details are fetched', () => {
    mockUseNavigation.mockReturnValue({
      activeFlow: 'investigation',
      selectedAsset: {
        space: 'cdf_cdm',
        externalId: 'pump-001',
        name: 'Feed Pump',
      },
      problemDescription: 'Leak',
      currentPage: 'equipment-overview',
      navigate: vi.fn(),
      resetFlow: vi.fn(),
      startInvestigationFlow: vi.fn(),
    } as never);
    mockUseInvestigationSessionKey.mockReturnValue(null);
    mockUseAssetDetails.mockReturnValue({
      data: undefined,
      isLoading: true,
      error: null,
      refetch: vi.fn(),
      isFetching: false,
    } as never);

    renderPage();
    expect(screen.getByText(/loading asset details/i)).toBeInTheDocument();
  });

  it('shows error state with retry for asset details', async () => {
    const user = userEvent.setup();
    const refetch = vi.fn();

    mockUseNavigation.mockReturnValue({
      activeFlow: 'investigation',
      selectedAsset: {
        space: 'cdf_cdm',
        externalId: 'pump-001',
        name: 'Feed Pump',
      },
      problemDescription: 'Leak',
      currentPage: 'equipment-overview',
      navigate: vi.fn(),
      resetFlow: vi.fn(),
      startInvestigationFlow: vi.fn(),
    } as never);
    mockUseInvestigationSessionKey.mockReturnValue(null);
    mockUseAssetDetails.mockReturnValue({
      data: undefined,
      isLoading: false,
      error: new Error('CDF unavailable'),
      refetch,
      isFetching: false,
    } as never);

    renderPage();

    expect(screen.getByText(/could not load asset details/i)).toBeInTheDocument();
    await user.click(screen.getByRole('button', { name: /retry/i }));
    expect(refetch).toHaveBeenCalled();
  });

  it('navigates to data retrieval when continue is clicked', async () => {
    const beginDataRetrieval = vi.fn();

    mockUseNavigation.mockReturnValue({
      activeFlow: 'investigation',
      selectedAsset: {
        space: 'cdf_cdm',
        externalId: 'pump-001',
        name: 'Feed Pump',
      },
      problemDescription: 'Leak',
      currentPage: 'equipment-overview',
      navigate: vi.fn(),
      resetFlow: vi.fn(),
      startInvestigationFlow: vi.fn(),
      beginDataRetrieval,
      fetchStoredSession: vi.fn(async () => null),
      investigationEvidenceCache: {},
      rcaCache: {},
      activeSessionKey: 'cdf_cdm:pump-001|id:abc',
    } as never);
    mockUseInvestigationSessionKey.mockReturnValue(null);

    mockUseAssetDetails.mockReturnValue({
      data: {
        space: 'cdf_cdm',
        externalId: 'pump-001',
        name: 'Feed Pump',
        description: '',
        properties: {},
      },
      isLoading: false,
      error: null,
      refetch: vi.fn(),
      isFetching: false,
    } as never);

    renderPage();

    await userEvent.click(screen.getByRole('button', { name: 'Start data retrieval' }));
    expect(beginDataRetrieval).toHaveBeenCalledWith('run-fresh');
  });
});
