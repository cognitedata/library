export const truncate = (str?: string, n = 20) => {
  if (!str) return;
  return str.length > n ? `${str.slice(0, n - 1)}...` : str;
};
