export const useTranslation = (_: string) => {
  const translate = (__: string, referenceValue: string, ___ = {}) => {
    return referenceValue;
  };

  return {
    t: translate,
  };
};
