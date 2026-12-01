import { useContext } from 'react';

import { HostAppContext } from '@/contexts/hostAppContext';

export function useHostAppApi() {
  return useContext(HostAppContext);
}
