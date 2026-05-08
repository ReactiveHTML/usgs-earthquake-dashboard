export const POLL_INTERVAL_MS = 60_000;
export const RECENT_WINDOW_MS = 30 * 60_000;

export const FEEDS = {
  all_hour: {
    label: 'All earthquakes, past hour',
    url: 'https://earthquake.usgs.gov/earthquakes/feed/v1.0/summary/all_hour.geojson',
  },
  all_day: {
    label: 'All earthquakes, past day',
    url: 'https://earthquake.usgs.gov/earthquakes/feed/v1.0/summary/all_day.geojson',
  },
  strong_day: {
    label: 'M 4.5+, past day',
    url: 'https://earthquake.usgs.gov/earthquakes/feed/v1.0/summary/4.5_day.geojson',
  },
} as const;

export type FeedKey = keyof typeof FEEDS;
