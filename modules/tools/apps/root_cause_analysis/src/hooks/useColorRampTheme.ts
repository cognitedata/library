import { createContext, useContext } from 'react';

import {
  applyColorRampToDocument,
  bootstrapColorRampTheme,
  persistColorRampId,
  type ColorRampId,
  type ColorRampOption,
} from '@/lib/colorRampTheme';

export interface ColorRampThemeViewModel {
  colorRampId: ColorRampId;
  options: ColorRampOption[];
  setColorRampId: (rampId: ColorRampId) => void;
}

export type ColorRampThemeProviderDeps = {
  bootstrapColorRampTheme: typeof bootstrapColorRampTheme;
  applyColorRampToDocument: typeof applyColorRampToDocument;
  persistColorRampId: typeof persistColorRampId;
};

export const defaultColorRampThemeProviderDeps: ColorRampThemeProviderDeps = {
  bootstrapColorRampTheme,
  applyColorRampToDocument,
  persistColorRampId,
};

export const ColorRampThemeContext = createContext<ColorRampThemeViewModel | null>(null);

export const ColorRampThemeProviderContext = createContext<ColorRampThemeProviderDeps>(
  defaultColorRampThemeProviderDeps,
);

export function useColorRampTheme(): ColorRampThemeViewModel {
  const context = useContext(ColorRampThemeContext);
  if (!context) {
    throw new Error('useColorRampTheme must be used within ColorRampThemeProvider');
  }
  return context;
}
