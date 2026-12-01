import { useNavigation } from '@/hooks/useNavigation';

export function useInvestigationSessionKey(): string | null {
  const { activeSessionKey } = useNavigation();
  return activeSessionKey;
}
