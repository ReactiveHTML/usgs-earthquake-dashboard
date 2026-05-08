import type { FeedKey } from './feeds';

export type SortMode = 'newest' | 'strongest';

export type UsgsFeed = {
  metadata?: {
    count?: number;
    generated?: number;
    title?: string;
  };
  features?: UsgsFeature[];
};

export type UsgsFeature = {
  id?: string;
  properties?: {
    mag?: number | null;
    place?: string | null;
    time?: number | null;
    tsunami?: number | null;
    url?: string | null;
    title?: string | null;
  };
  geometry?: {
    coordinates?: Array<number | null>;
  };
};

export type EarthquakeEvent = {
  id: string;
  magnitude: number | null;
  place: string;
  time: number | null;
  tsunami: boolean;
  url: string | null;
  depthKm: number | null;
  title: string;
};

export type FeedSnapshot = {
  key: FeedKey;
  feedLabel: string;
  feedUrl: string;
  title: string;
  generatedAt: number | null;
  fetchedAt: number;
  events: EarthquakeEvent[];
};

export type DashboardState = {
  activeFeed: FeedKey;
  snapshot: FeedSnapshot | null;
  isLoading: boolean;
  isRefreshing: boolean;
  error: string | null;
};

export type DashboardAction =
  | { type: 'feed-selected'; feedKey: FeedKey }
  | { type: 'loading'; feedKey: FeedKey }
  | { type: 'success'; feedKey: FeedKey; snapshot: FeedSnapshot }
  | { type: 'error'; feedKey: FeedKey; message: string };

export type SummaryMetric = {
  label: string;
  value: string;
  tone: 'neutral' | 'accent' | 'danger' | 'warning';
  note: string;
};

export type Bucket = {
  label: string;
  count: number;
};
