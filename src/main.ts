import './style.css';

import { rml, Value } from 'rimmel';
import {
  Subject,
  catchError,
  combineLatest,
  concat,
  distinctUntilChanged,
  filter,
  from,
  map,
  merge,
  of,
  pairwise,
  scan,
  share,
  shareReplay,
  skip,
  startWith,
  switchMap,
  timer,
  withLatestFrom,
} from 'rxjs';

const POLL_INTERVAL_MS = 60_000;
const RECENT_WINDOW_MS = 30 * 60_000;

const FEEDS = {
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

type FeedKey = keyof typeof FEEDS;
type SortMode = 'newest' | 'strongest';

type UsgsFeed = {
  metadata?: {
    count?: number;
    generated?: number;
    title?: string;
  };
  features?: UsgsFeature[];
};

type UsgsFeature = {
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

type EarthquakeEvent = {
  id: string;
  magnitude: number | null;
  place: string;
  time: number | null;
  tsunami: boolean;
  url: string | null;
  depthKm: number | null;
  title: string;
};

type FeedSnapshot = {
  key: FeedKey;
  feedLabel: string;
  feedUrl: string;
  title: string;
  generatedAt: number | null;
  fetchedAt: number;
  events: EarthquakeEvent[];
};

type DashboardState = {
  activeFeed: FeedKey;
  snapshot: FeedSnapshot | null;
  isLoading: boolean;
  isRefreshing: boolean;
  error: string | null;
};

type DashboardAction =
  | { type: 'feed-selected'; feedKey: FeedKey }
  | { type: 'loading'; feedKey: FeedKey }
  | { type: 'success'; feedKey: FeedKey; snapshot: FeedSnapshot }
  | { type: 'error'; feedKey: FeedKey; message: string };

type SummaryMetric = {
  label: string;
  value: string;
  tone: 'neutral' | 'accent' | 'danger' | 'warning';
  note: string;
};

type Bucket = {
  label: string;
  count: number;
};

const formatTimestamp = new Intl.DateTimeFormat(undefined, {
  dateStyle: 'medium',
  timeStyle: 'short',
});

const formatCompactTime = new Intl.DateTimeFormat(undefined, {
  hour: 'numeric',
  minute: '2-digit',
});

const formatMagnitude = (value: number | null) =>
  value == null || Number.isNaN(value) ? '—' : value.toFixed(1);

const formatDepth = (value: number | null) =>
  value == null || Number.isNaN(value) ? '—' : `${value.toFixed(1)} km`;

const formatTime = (value: number | null) => (value ? formatTimestamp.format(value) : 'Unknown time');

const formatRelativeMinutes = (value: number | null) => {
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

const toMagnitudeClass = (value: number | null) => {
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

const toErrorMessage = (error: unknown) => {
  if (error instanceof Error) {
    return error.message;
  }

  return 'Unable to refresh the USGS feed.';
};

const normalizeEvent = (feature: UsgsFeature, index: number): EarthquakeEvent => {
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

const fetchFeed = async (feedKey: FeedKey): Promise<FeedSnapshot> => {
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

const renderMetrics = (metrics: SummaryMetric[]) =>
  rml`${metrics.map(
    (metric) => rml`
      <article class="metric-card tone-${metric.tone}">
        <span class="metric-label">${metric.label}</span>
        <strong class="metric-value">${metric.value}</strong>
        <span class="metric-note">${metric.note}</span>
      </article>
    `,
  )}`;

const renderMagnitudeDistribution = (buckets: Bucket[]) => {
  const max = Math.max(...buckets.map((bucket) => bucket.count), 1);

  return rml`${buckets.map(
    (bucket) => rml`
      <div class="bucket-row">
        <span>${bucket.label}</span>
        <div class="bucket-bar">
          <span style="width: ${(bucket.count / max) * 100}%"></span>
        </div>
        <strong>${bucket.count}</strong>
      </div>
    `,
  )}`;
};

const renderActivityStrip = (buckets: Bucket[]) => {
  const max = Math.max(...buckets.map((bucket) => bucket.count), 1);

  return rml`
    <div class="activity-strip">
      ${buckets.map(
        (bucket) => rml`
          <div class="activity-bar" title="${bucket.label}: ${bucket.count}">
            <span style="height: ${Math.max(10, (bucket.count / max) * 100)}%"></span>
          </div>
        `,
      )}
    </div>
  `;
};

const renderTopEvents = (events: EarthquakeEvent[]) =>
  events.length === 0
    ? rml`<p class="empty-state">No events match the current feed.</p>`
    : rml`
        <ol class="top-events">
          ${events.map(
            (event) => rml`
              <li class="${toMagnitudeClass(event.magnitude)}">
                <div>
                  <strong>M ${formatMagnitude(event.magnitude)}</strong>
                  <span>${event.place}</span>
                </div>
                <time>${formatRelativeMinutes(event.time)}</time>
              </li>
            `,
          )}
        </ol>
      `;

const renderNewEvents = (events: EarthquakeEvent[]) =>
  events.length === 0
    ? rml`<p class="empty-state">No newly arrived events yet for the current feed.</p>`
    : rml`
        <ul class="new-events">
          ${events.map(
            (event) => rml`
              <li class="${toMagnitudeClass(event.magnitude)}">
                <div>
                  <strong>M ${formatMagnitude(event.magnitude)}</strong>
                  <span>${event.place}</span>
                </div>
                <time>${formatTime(event.time)}</time>
              </li>
            `,
          )}
        </ul>
      `;

const renderTableRows = (events: EarthquakeEvent[]) =>
  events.length === 0
    ? rml`
        <tr>
          <td class="empty-table" colspan="5">No earthquakes match the current filters.</td>
        </tr>
      `
    : rml`${events.map(
        (event) => rml`
          <tr class="${toMagnitudeClass(event.magnitude)}">
            <td>
              <span class="magnitude-pill">${formatMagnitude(event.magnitude)}</span>
            </td>
            <td>
              ${
                event.url
                  ? rml`<a href="${event.url}" target="_blank" rel="noreferrer">${event.place}</a>`
                  : event.place
              }
            </td>
            <td>${formatTime(event.time)}</td>
            <td>${formatDepth(event.depthKm)}</td>
            <td>${event.tsunami ? 'Yes' : 'No'}</td>
          </tr>
        `,
      )}`;

const app = () => {
  const feedSelectionInput = new Subject<string>();
  const manualRefresh = new Subject<Event>();
  const placeFilterInput = new Subject<string>();
  const minMagnitudeInput = new Subject<string>();
  const sortInput = new Subject<string>();
  const recentOnlyInput = new Subject<Event>();

  const selectedFeed = feedSelectionInput.pipe(
    startWith('all_hour'),
    map((value) => (value in FEEDS ? (value as FeedKey) : 'all_hour')),
    distinctUntilChanged(),
    shareReplay({ bufferSize: 1, refCount: true }),
  );

  const placeFilter = placeFilterInput.pipe(
    startWith(''),
    map((value) => value.trim().toLowerCase()),
    distinctUntilChanged(),
    shareReplay({ bufferSize: 1, refCount: true }),
  );

  const minMagnitude = minMagnitudeInput.pipe(
    startWith('0'),
    map((value) => {
      const parsed = Number(value);
      return Number.isFinite(parsed) ? parsed : 0;
    }),
    distinctUntilChanged(),
    shareReplay({ bufferSize: 1, refCount: true }),
  );

  const sortMode = sortInput.pipe(
    startWith('newest'),
    map((value) => (value === 'strongest' ? 'strongest' : 'newest')),
    distinctUntilChanged(),
    shareReplay({ bufferSize: 1, refCount: true }),
  );

  const recentOnly = recentOnlyInput.pipe(
    map((event) => (event.target as HTMLInputElement).checked),
    startWith(false),
    distinctUntilChanged(),
    shareReplay({ bufferSize: 1, refCount: true }),
  );

  // Polls continuously, while feed changes and button clicks can force a new fetch.
  const refreshRequest = merge(
    timer(0, POLL_INTERVAL_MS).pipe(map(() => ({ reason: 'poll' as const }))),
    manualRefresh.pipe(map(() => ({ reason: 'manual' as const }))),
    selectedFeed.pipe(skip(1), map(() => ({ reason: 'feed-change' as const }))),
  ).pipe(
    withLatestFrom(selectedFeed),
    map(([trigger, feedKey]) => ({ reason: trigger.reason, feedKey })),
    share(),
  );

  const dashboardState = merge(
    selectedFeed.pipe(map((feedKey): DashboardAction => ({ type: 'feed-selected', feedKey }))),
    refreshRequest.pipe(
      switchMap(({ feedKey }) =>
        concat(
          of<DashboardAction>({ type: 'loading', feedKey }),
          from(fetchFeed(feedKey)).pipe(
            map((snapshot): DashboardAction => ({ type: 'success', feedKey, snapshot })),
            catchError((error) => of<DashboardAction>({ type: 'error', feedKey, message: toErrorMessage(error) })),
          ),
        ),
      ),
    ),
  ).pipe(
    scan<DashboardAction, DashboardState>(
      (state, action) => {
        if (action.type === 'feed-selected') {
          return {
            ...state,
            activeFeed: action.feedKey,
            error: null,
          };
        }

        if (action.type === 'loading') {
          return {
            ...state,
            activeFeed: action.feedKey,
            isLoading: state.snapshot === null,
            isRefreshing: state.snapshot !== null,
            error: null,
          };
        }

        if (action.type === 'success') {
          return {
            activeFeed: action.feedKey,
            snapshot: action.snapshot,
            isLoading: false,
            isRefreshing: false,
            error: null,
          };
        }

        return {
          ...state,
          activeFeed: action.feedKey,
          isLoading: false,
          isRefreshing: false,
          error: action.message,
        };
      },
      {
        activeFeed: 'all_hour',
        snapshot: null,
        isLoading: true,
        isRefreshing: false,
        error: null,
      },
    ),
    startWith({
      activeFeed: 'all_hour',
      snapshot: null,
      isLoading: true,
      isRefreshing: false,
      error: null,
    }),
    shareReplay({ bufferSize: 1, refCount: true }),
  );

  const snapshot = dashboardState.pipe(
    map((state) => state.snapshot),
    shareReplay({ bufferSize: 1, refCount: true }),
  );

  const stableSnapshot = snapshot.pipe(
    filter((value): value is FeedSnapshot => value !== null),
    distinctUntilChanged((left, right) => left.fetchedAt === right.fetchedAt),
    shareReplay({ bufferSize: 1, refCount: true }),
  );

  const visibleEvents = combineLatest([stableSnapshot, placeFilter, minMagnitude, sortMode, recentOnly]).pipe(
    map(([currentSnapshot, placeQuery, minimumMagnitude, currentSort, onlyRecent]) => {
      const cutoff = Date.now() - RECENT_WINDOW_MS;

      const filtered = currentSnapshot.events.filter((event) => {
        const matchesPlace = placeQuery === '' || event.place.toLowerCase().includes(placeQuery);
        const matchesMagnitude = (event.magnitude ?? Number.NEGATIVE_INFINITY) >= minimumMagnitude;
        const matchesFreshness = !onlyRecent || (event.time != null && event.time >= cutoff);

        return matchesPlace && matchesMagnitude && matchesFreshness;
      });

      const sorted = filtered.slice().sort((left, right) => {
        if (currentSort === 'strongest') {
          return (right.magnitude ?? Number.NEGATIVE_INFINITY) - (left.magnitude ?? Number.NEGATIVE_INFINITY);
        }

        return (right.time ?? 0) - (left.time ?? 0);
      });

      return sorted;
    }),
    shareReplay({ bufferSize: 1, refCount: true }),
  );

  const summaryMetrics = combineLatest([stableSnapshot, minMagnitude]).pipe(
    map(([currentSnapshot, minimumMagnitude]) => {
      const strongest = currentSnapshot.events.reduce<number | null>((max, event) => {
        if (event.magnitude == null) {
          return max;
        }

        if (max == null || event.magnitude > max) {
          return event.magnitude;
        }

        return max;
      }, null);

      const tsunamiCount = currentSnapshot.events.filter((event) => event.tsunami).length;
      const thresholdCount = currentSnapshot.events.filter(
        (event) => (event.magnitude ?? Number.NEGATIVE_INFINITY) >= minimumMagnitude,
      ).length;

      return [
        {
          label: 'Current feed events',
          value: String(currentSnapshot.events.length),
          tone: 'neutral',
          note: currentSnapshot.feedLabel,
        },
        {
          label: 'Strongest magnitude',
          value: `M ${formatMagnitude(strongest)}`,
          tone: 'danger',
          note: strongest != null && strongest >= 5 ? 'Heightened activity' : 'Within typical range',
        },
        {
          label: 'Tsunami flagged',
          value: String(tsunamiCount),
          tone: tsunamiCount > 0 ? 'warning' : 'neutral',
          note: tsunamiCount > 0 ? 'Review flagged events' : 'No tsunami flags in feed',
        },
        {
          label: `At or above M ${minimumMagnitude.toFixed(1)}`,
          value: String(thresholdCount),
          tone: thresholdCount > 0 ? 'accent' : 'neutral',
          note: 'Uses the live minimum magnitude control',
        },
      ] satisfies SummaryMetric[];
    }),
    shareReplay({ bufferSize: 1, refCount: true }),
  );

  const magnitudeDistribution = stableSnapshot.pipe(
    map((currentSnapshot) => {
      const buckets = [
        { label: '< 1.0', count: 0 },
        { label: '1.0-2.9', count: 0 },
        { label: '3.0-4.9', count: 0 },
        { label: '5.0+', count: 0 },
      ];

      currentSnapshot.events.forEach((event) => {
        const magnitude = event.magnitude ?? Number.NEGATIVE_INFINITY;

        if (magnitude < 1) {
          buckets[0].count += 1;
        } else if (magnitude < 3) {
          buckets[1].count += 1;
        } else if (magnitude < 5) {
          buckets[2].count += 1;
        } else {
          buckets[3].count += 1;
        }
      });

      return buckets;
    }),
    shareReplay({ bufferSize: 1, refCount: true }),
  );

  const activityBuckets = stableSnapshot.pipe(
    map((currentSnapshot) => {
      const now = Date.now();
      const bucketWidth = 10 * 60_000;

      return Array.from({ length: 12 }, (_, index) => {
        const end = now - index * bucketWidth;
        const start = end - bucketWidth;
        const count = currentSnapshot.events.filter(
          (event) => event.time != null && event.time >= start && event.time < end,
        ).length;

        return {
          label: `${formatCompactTime.format(start)}-${formatCompactTime.format(end)}`,
          count,
        };
      }).reverse();
    }),
    shareReplay({ bufferSize: 1, refCount: true }),
  );

  const strongestFive = stableSnapshot.pipe(
    map((currentSnapshot) =>
      currentSnapshot.events
        .slice()
        .sort((left, right) => (right.magnitude ?? Number.NEGATIVE_INFINITY) - (left.magnitude ?? Number.NEGATIVE_INFINITY))
        .slice(0, 5),
    ),
    shareReplay({ bufferSize: 1, refCount: true }),
  );

  const newEvents = stableSnapshot.pipe(
    pairwise(),
    map(([previousSnapshot, currentSnapshot]) => {
      if (previousSnapshot.key !== currentSnapshot.key) {
        return [];
      }

      const previousIds = new Set(previousSnapshot.events.map((event) => event.id));
      return currentSnapshot.events.filter((event) => !previousIds.has(event.id)).slice(0, 6);
    }),
    startWith([] as EarthquakeEvent[]),
    shareReplay({ bufferSize: 1, refCount: true }),
  );

  const headerMeta = combineLatest([dashboardState, selectedFeed]).pipe(
    map(([state, feedKey]) => {
      const currentSnapshot = state.snapshot;
      const staleLabel =
        currentSnapshot && currentSnapshot.key !== feedKey ? `Showing cached ${currentSnapshot.feedLabel} data.` : null;

      return {
        lastUpdated: currentSnapshot ? formatTime(currentSnapshot.generatedAt ?? currentSnapshot.fetchedAt) : 'Waiting for first fetch…',
        feedLabel: FEEDS[feedKey].label,
        staleLabel,
        loadingLabel: state.isLoading ? 'Loading live feed…' : state.isRefreshing ? 'Refreshing…' : 'Live',
      };
    }),
    shareReplay({ bufferSize: 1, refCount: true }),
  );

  const hasSnapshot = snapshot.pipe(
    map((value) => value !== null),
    distinctUntilChanged(),
    startWith(false),
    shareReplay({ bufferSize: 1, refCount: true }),
  );

  const hasError = dashboardState.pipe(
    map((state) => state.error !== null),
    distinctUntilChanged(),
    startWith(false),
    shareReplay({ bufferSize: 1, refCount: true }),
  );

  const errorMessage = dashboardState.pipe(
    map((state) => (state.error ? `Refresh failed. Previous successful data remains visible. ${state.error}` : '')),
    startWith(''),
    shareReplay({ bufferSize: 1, refCount: true }),
  );

  const showInitialLoading = dashboardState.pipe(
    map((state) => state.isLoading && state.snapshot === null),
    distinctUntilChanged(),
    startWith(true),
    shareReplay({ bufferSize: 1, refCount: true }),
  );

  const snapshotTitle = snapshot.pipe(
    map((currentSnapshot) => currentSnapshot?.title ?? 'Waiting for the first successful snapshot…'),
    startWith('Waiting for the first successful snapshot…'),
    shareReplay({ bufferSize: 1, refCount: true }),
  );

  return rml`
    <main class="app-shell">
      <header class="hero">
        <div>
          <p class="eyebrow">USGS GeoJSON + Rimmel.js + RxJS</p>
          <h1>Reactive Earthquake Monitor</h1>
          <p class="hero-copy">
            A stream-oriented dashboard that polls public earthquake feeds, derives live metrics, and keeps the UI in sync
            under continuous updates.
          </p>
        </div>

        <div class="hero-toolbar">
          <label class="field compact">
            <span>Feed</span>
            <select onchange="${Value(feedSelectionInput)}">
              <option value="all_hour" selected>Past hour</option>
              <option value="all_day">Past day</option>
              <option value="strong_day">M 4.5+ day</option>
            </select>
          </label>

          <button class="refresh-button" onclick="${manualRefresh}">Refresh now</button>
        </div>

        <div class="hero-meta">
          <span>${headerMeta.pipe(map((meta) => `Feed: ${meta.feedLabel}`))}</span>
          <span>${headerMeta.pipe(map((meta) => `Last updated: ${meta.lastUpdated}`))}</span>
          <span class="status-pill">${headerMeta.pipe(map((meta) => meta.loadingLabel))}</span>
        </div>

        <div class="hero-footnote">
          ${headerMeta.pipe(map((meta) => meta.staleLabel || 'Polling every 60 seconds. Manual refresh uses the same fetch stream.'))}
        </div>
      </header>

      <div class="notice notice-error" hidden="${hasError.pipe(map((value) => !value))}">${errorMessage}</div>

      <div class="loading-shell" hidden="${showInitialLoading.pipe(map((value) => !value))}">
        <div class="spinner"></div>
        <p>Fetching the latest USGS GeoJSON feed…</p>
      </div>

      <section class="panel metrics-panel" hidden="${hasSnapshot.pipe(map((value) => !value))}">
        <div class="panel-heading">
          <h2>Summary metrics</h2>
          <p>Derived directly from the latest successful snapshot.</p>
        </div>
        <div class="metrics-grid">${summaryMetrics.pipe(map(renderMetrics))}</div>
      </section>

      <div class="content-grid" hidden="${hasSnapshot.pipe(map((value) => !value))}">
        <aside class="panel controls-panel">
          <div class="panel-heading">
            <h2>Controls</h2>
            <p>Each input is its own stream, combined into the live view model.</p>
          </div>

          <label class="field">
            <span>Place filter</span>
            <input type="search" placeholder="Search by place name" oninput="${Value(placeFilterInput)}" />
          </label>

          <label class="field">
            <span>Minimum magnitude</span>
            <input type="range" min="0" max="7" step="0.1" value="0" oninput="${Value(minMagnitudeInput)}" />
            <strong class="field-value">${minMagnitude.pipe(map((value) => `M ${value.toFixed(1)}`))}</strong>
          </label>

          <label class="field">
            <span>Sort order</span>
            <select onchange="${Value(sortInput)}">
              <option value="newest" selected>Newest first</option>
              <option value="strongest">Strongest first</option>
            </select>
          </label>

          <label class="toggle">
            <input type="checkbox" onchange="${recentOnlyInput}" />
            <span>Only show events from the last 30 minutes</span>
          </label>
        </aside>

        <section class="panel main-panel">
          <div class="panel-heading">
            <h2>Live event table</h2>
            <p>${snapshotTitle}</p>
          </div>
          <div class="table-wrap">
            <table>
              <thead>
                <tr>
                  <th>Mag</th>
                  <th>Place</th>
                  <th>Event time</th>
                  <th>Depth</th>
                  <th>Tsunami</th>
                </tr>
              </thead>
              <tbody>${visibleEvents.pipe(map(renderTableRows))}</tbody>
            </table>
          </div>
        </section>
      </div>

      <section class="summary-grid" hidden="${hasSnapshot.pipe(map((value) => !value))}">
        <article class="panel">
          <div class="panel-heading">
            <h2>Magnitude distribution</h2>
            <p>Simple bucketed counts with no charting dependency.</p>
          </div>
          ${magnitudeDistribution.pipe(map(renderMagnitudeDistribution))}
        </article>

        <article class="panel">
          <div class="panel-heading">
            <h2>Activity intensity</h2>
            <p>10-minute buckets across the last two hours.</p>
          </div>
          ${activityBuckets.pipe(map(renderActivityStrip))}
        </article>

        <article class="panel">
          <div class="panel-heading">
            <h2>Strongest five</h2>
            <p>Useful for quick triage when the feed is noisy.</p>
          </div>
          ${strongestFive.pipe(map(renderTopEvents))}
        </article>

        <article class="panel">
          <div class="panel-heading">
            <h2>New since last poll</h2>
            <p>Computed by comparing consecutive snapshots by event id.</p>
          </div>
          ${newEvents.pipe(map(renderNewEvents))}
        </article>
      </section>
    </main>
  `;
};

document.querySelector<HTMLDivElement>('#app')!.innerHTML = app();
