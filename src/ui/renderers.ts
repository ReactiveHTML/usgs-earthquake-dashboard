import { rml } from 'rimmel';
import type { Bucket, EarthquakeEvent, SummaryMetric } from '../domain/types';
import { formatDepth, formatMagnitude, formatRelativeMinutes, formatTime } from '../lib/format';
import { toMagnitudeClass } from '../lib/ui';

export const renderMetrics = (metrics: SummaryMetric[]) =>
  rml`${metrics.map(
    (metric) => rml`
      <article class="metric-card tone-${metric.tone}">
        <span class="metric-label">${metric.label}</span>
        <strong class="metric-value">${metric.value}</strong>
        <span class="metric-note">${metric.note}</span>
      </article>
    `,
  )}`;

export const renderMagnitudeDistribution = (buckets: Bucket[]) => {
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

export const renderActivityStrip = (buckets: Bucket[]) => {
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

export const renderTopEvents = (events: EarthquakeEvent[]) =>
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

export const renderNewEvents = (events: EarthquakeEvent[]) =>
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

export const renderTableRows = (events: EarthquakeEvent[]) =>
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
