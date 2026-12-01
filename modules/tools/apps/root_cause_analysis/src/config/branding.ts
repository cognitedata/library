import cogniteLogo from '@/assets/branding/logomark-small.svg';

/**
 * Central branding configuration.
 *
 * To customize for a customer deployment, edit this file and optionally add
 * logo assets under `src/assets/branding/`.
 */
export const branding = {
  appName: 'Asset RCA',
  tagline: 'Root cause analysis for industrial assets',
  productName: 'RCA',
  logo: {
    light: cogniteLogo,
    dark: null as string | null,
    alt: 'Cognite',
  },
  landing: {
    headline: 'Investigate equipment failures',
    subheadline: 'Gather evidence, analyze root causes, and export findings.',
    ctaLabel: 'New Investigation',
  },
  agent: {
    displayName: 'RCA Assistant',
  },
} as const;

export type Branding = typeof branding;
