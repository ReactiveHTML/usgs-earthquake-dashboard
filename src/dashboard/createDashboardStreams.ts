import { Subject, catchError, combineLatest, concat, distinctUntilChanged, filter, from, map, merge, of, pairwise, scan, share, shareReplay, skip, startWith, switchMap, timer, withLatestFrom } from 'rxjs';
import { fetchFeed } from '../data/usgs';
import { FEEDS, POLL_INTERVAL_MS, RECENT_WINDOW_MS, type FeedKey } from '../domain/feeds';
import type { Bucket, DashboardAction, DashboardState, EarthquakeEvent, FeedSnapshot, SortMode, SummaryMetric } from '../domain/types';
import { formatCompactTime, formatMagnitude, formatTime } from '../lib/format';
import { toErrorMessage } from '../lib/ui';

const initialState: DashboardState = {
  activeFeed: 'all_hour',
  snapshot: null,
  isLoading: true,
  isRefreshing: false,
  error: null,
};

export const createDashboardStreams = () => {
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
    map((value): SortMode => (value === 'strongest' ? 'strongest' : 'newest')),
    distinctUntilChanged(),
    shareReplay({ bufferSize: 1, refCount: true }),
  );

  const recentOnly = recentOnlyInput.pipe(
    map((event) => (event.target as HTMLInputElement).checked),
    startWith(false),
    distinctUntilChanged(),
    shareReplay({ bufferSize: 1, refCount: true }),
  );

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
    scan<DashboardAction, DashboardState>((state, action) => {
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
    }, initialState),
    startWith(initialState),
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

      return filtered.slice().sort((left, right) => {
        if (currentSort === 'strongest') {
          return (right.magnitude ?? Number.NEGATIVE_INFINITY) - (left.magnitude ?? Number.NEGATIVE_INFINITY);
        }

        return (right.time ?? 0) - (left.time ?? 0);
      });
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
      const buckets: Bucket[] = [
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

  return {
    inputs: {
      feedSelectionInput,
      manualRefresh,
      placeFilterInput,
      minMagnitudeInput,
      sortInput,
      recentOnlyInput,
    },
    streams: {
      minMagnitude,
      visibleEvents,
      summaryMetrics,
      magnitudeDistribution,
      activityBuckets,
      strongestFive,
      newEvents,
      headerMeta,
      hasSnapshot,
      hasError,
      errorMessage,
      showInitialLoading,
      snapshotTitle,
    },
  };
};
