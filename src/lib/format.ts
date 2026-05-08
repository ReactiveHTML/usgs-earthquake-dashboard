export const formatTimestamp = new Intl.DateTimeFormat(undefined, {
  dateStyle: 'medium',
  timeStyle: 'short',
});

export const formatCompactTime = new Intl.DateTimeFormat(undefined, {
  hour: 'numeric',
  minute: '2-digit',
});

export const formatMagnitude = (value: number | null) =>
  value == null || Number.isNaN(value) ? '—' : value.toFixed(1);

export const formatDepth = (value: number | null) =>
  value == null || Number.isNaN(value) ? '—' : `${value.toFixed(1)} km`;

export const formatTime = (value: number | null) => (value ? formatTimestamp.format(value) : 'Unknown time');

export const formatRelativeMinutes = (value: number | null) => {
  if (!value) {
    return 'Unknown age';
  }

  const minutes = Math.max(0, Math.round((Date.now() - value) / 60_000));

  if (minutes < 1) {
    return 'Just now';
  }

  if (minutes < 60) {
    return `${minutes}m ago`;
  }

  const hours = Math.round(minutes / 60);
  return `${hours}h ago`;
};
