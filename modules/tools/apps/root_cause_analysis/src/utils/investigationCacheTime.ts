export function formatInvestigationCacheAge(iso: string): string {
  const saved = new Date(iso);
  if (Number.isNaN(saved.getTime())) return 'previously';

  const diffMs = Date.now() - saved.getTime();
  const minutes = Math.floor(diffMs / 60_000);
  if (minutes < 1) return 'just now';
  if (minutes < 60) return `${minutes}m ago`;
  const hours = Math.floor(minutes / 60);
  if (hours < 48) return `${hours}h ago`;
  const days = Math.floor(hours / 24);
  return `${days}d ago`;
}
