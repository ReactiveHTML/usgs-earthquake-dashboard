import { rml, Value } from 'rimmel';
import { map } from 'rxjs';
import { createDashboardStreams } from '../dashboard/createDashboardStreams';
import { renderActivityStrip, renderMagnitudeDistribution, renderMetrics, renderNewEvents, renderTableRows, renderTopEvents } from './renderers';

export const app = () => {
  const { inputs, streams } = createDashboardStreams();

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
            <select onchange="${Value(inputs.feedSelectionInput)}">
              <option value="all_hour" selected>Past hour</option>
              <option value="all_day">Past day</option>
              <option value="strong_day">M 4.5+ day</option>
            </select>
          </label>

          <button class="refresh-button" onclick="${inputs.manualRefresh}">Refresh now</button>
        </div>

        <div class="hero-meta">
          <span>${streams.headerMeta.pipe(map((meta) => `Feed: ${meta.feedLabel}`))}</span>
          <span>${streams.headerMeta.pipe(map((meta) => `Last updated: ${meta.lastUpdated}`))}</span>
          <span class="status-pill">${streams.headerMeta.pipe(map((meta) => meta.loadingLabel))}</span>
        </div>

        <div class="hero-footnote">
          ${streams.headerMeta.pipe(map((meta) => meta.staleLabel || 'Polling every 60 seconds. Manual refresh uses the same fetch stream.'))}
        </div>
      </header>

      <div class="notice notice-error" hidden="${streams.hasError.pipe(map((value) => !value))}">${streams.errorMessage}</div>

      <div class="loading-shell" hidden="${streams.showInitialLoading.pipe(map((value) => !value))}">
        <div class="spinner"></div>
        <p>Fetching the latest USGS GeoJSON feed…</p>
      </div>

      <section class="panel metrics-panel" hidden="${streams.hasSnapshot.pipe(map((value) => !value))}">
        <div class="panel-heading">
          <h2>Summary metrics</h2>
          <p>Derived directly from the latest successful snapshot.</p>
        </div>
        <div class="metrics-grid">${streams.summaryMetrics.pipe(map(renderMetrics))}</div>
      </section>

      <div class="content-grid" hidden="${streams.hasSnapshot.pipe(map((value) => !value))}">
        <aside class="panel controls-panel">
          <div class="panel-heading">
            <h2>Controls</h2>
            <p>Each input is its own stream, combined into the live view model.</p>
          </div>

          <label class="field">
            <span>Place filter</span>
            <input type="search" placeholder="Search by place name" oninput="${Value(inputs.placeFilterInput)}" />
          </label>

          <label class="field">
            <span>Minimum magnitude</span>
            <input type="range" min="0" max="7" step="0.1" value="0" oninput="${Value(inputs.minMagnitudeInput)}" />
            <strong class="field-value">${streams.minMagnitude.pipe(map((value) => `M ${value.toFixed(1)}`))}</strong>
          </label>

          <label class="field">
            <span>Sort order</span>
            <select onchange="${Value(inputs.sortInput)}">
              <option value="newest" selected>Newest first</option>
              <option value="strongest">Strongest first</option>
            </select>
          </label>

          <label class="toggle">
            <input type="checkbox" onchange="${inputs.recentOnlyInput}" />
            <span>Only show events from the last 30 minutes</span>
          </label>
        </aside>

        <section class="panel main-panel">
          <div class="panel-heading">
            <h2>Live event table</h2>
            <p>${streams.snapshotTitle}</p>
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
              <tbody>${streams.visibleEvents.pipe(map(renderTableRows))}</tbody>
            </table>
          </div>
        </section>
      </div>

      <section class="summary-grid" hidden="${streams.hasSnapshot.pipe(map((value) => !value))}">
        <article class="panel">
          <div class="panel-heading">
            <h2>Magnitude distribution</h2>
            <p>Simple bucketed counts with no charting dependency.</p>
          </div>
          ${streams.magnitudeDistribution.pipe(map(renderMagnitudeDistribution))}
        </article>

        <article class="panel">
          <div class="panel-heading">
            <h2>Activity intensity</h2>
            <p>10-minute buckets across the last two hours.</p>
          </div>
          ${streams.activityBuckets.pipe(map(renderActivityStrip))}
        </article>

        <article class="panel">
          <div class="panel-heading">
            <h2>Strongest five</h2>
            <p>Useful for quick triage when the feed is noisy.</p>
          </div>
          ${streams.strongestFive.pipe(map(renderTopEvents))}
        </article>

        <article class="panel">
          <div class="panel-heading">
            <h2>New since last poll</h2>
            <p>Computed by comparing consecutive snapshots by event id.</p>
          </div>
          ${streams.newEvents.pipe(map(renderNewEvents))}
        </article>
      </section>
    </main>
  `;
};
