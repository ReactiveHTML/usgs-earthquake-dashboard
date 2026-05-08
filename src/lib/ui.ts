export const toMagnitudeClass = (value: number | null) => {
  if (value == null) {
    return 'mag-unknown';
  }

  if (value >= 5) {
    return 'mag-major';
  }

  if (value >= 4) {
    return 'mag-strong';
  }

  if (value >= 2.5) {
    return 'mag-elevated';
  }

  return 'mag-low';
};

export const toErrorMessage = (error: unknown) => {
  if (error instanceof Error) {
    return error.message;
  }

  return 'Unable to refresh the USGS feed.';
};
