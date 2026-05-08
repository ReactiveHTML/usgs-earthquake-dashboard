import { FEEDS, type FeedKey } from '../domain/feeds';
import type { EarthquakeEvent, FeedSnapshot, UsgsFeature, UsgsFeed } from '../domain/types';
import { formatMagnitude } from '../lib/format';

export const normalizeEvent = (feature: UsgsFeature, index: number): EarthquakeEvent => {
  const coordinates = feature.geometry?.coordinates ?? [];
  const place = feature.properties?.place?.trim() || 'Unknown location';
  const magnitude = typeof feature.properties?.mag === 'number' ? feature.properties.mag : null;
  const time = typeof feature.properties?.time === 'number' ? feature.properties.time : null;
  const depthKm = typeof coordinates[2] === 'number' ? coordinates[2] : null;
  const title = feature.properties?.title?.trim() || `${formatMagnitude(magnitude)} • ${place}`;

  return {
    id: feature.id || `${place}-${time ?? index}-${index}`,
    magnitude,
    place,
    time,
    tsunami: feature.properties?.tsunami === 1,
    url: feature.properties?.url || null,
    depthKm,
    title,
  };
};

export const fetchFeed = async (feedKey: FeedKey): Promise<FeedSnapshot> => {
  const response = await fetch(FEEDS[feedKey].url, { cache: 'no-store' });

  if (!response.ok) {
    throw new Error(`USGS responded with ${response.status}.`);
  }

  const payload = (await response.json()) as UsgsFeed;
  const events = (payload.features ?? []).map(normalizeEvent);

  return {
    key: feedKey,
    feedLabel: FEEDS[feedKey].label,
    feedUrl: FEEDS[feedKey].url,
    title: payload.metadata?.title || FEEDS[feedKey].label,
    generatedAt: payload.metadata?.generated ?? null,
    fetchedAt: Date.now(),
    events,
  };
};
