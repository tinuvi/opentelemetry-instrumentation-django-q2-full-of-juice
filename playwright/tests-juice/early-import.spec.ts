import { expect, test } from '@playwright/test';

import { unique } from '../helpers/data';
import {
  enqueueEarlyImport,
  fetchTraceWhenReady,
  parentOf,
  serviceOf,
  spanByOperation,
  spansByKind,
  tag,
} from '../helpers/jaeger';
import { countMatching, fetchPrometheusUntil } from '../helpers/prometheus';

const PUBLISH_HISTOGRAM_COUNT = 'django_q2_publish_duration_seconds_count';
const PUBLISH_HISTOGRAM_SUM = 'django_q2_publish_duration_seconds_sum';

// What this proves end-to-end on `django-q2-full-of-juice`
// =========================================================
// On upstream `django-q2` the PRODUCER span comes from a wrapper around
// `django_q.tasks.async_task`, so a module that ran
// `from django_q.tasks import async_task` before `instrument()` — it holds the
// function underneath — gets a span that is over before the broker call starts
// and no `django_q2.publish.duration` sample
// (playwright/tests/early-import.spec.ts pins both on the upstream stack).
//
// The fork sends `post_enqueue` when `async_task` is about to return, paired
// with `pre_enqueue`. Both fire inside the function whichever reference the
// caller holds, and the instrumentor opens the PRODUCER span on the first and
// closes it on the second. `/api/enqueue-early-import/` enqueues through a
// reference taken too early for the wrapper and opens a `broker-insert` span
// while the queue row is saved: here it must land under the PRODUCER span.
test.describe('juice fork — async_task imported before instrument() is timed by the signal pair', () => {
  test('PRODUCER span brackets the broker call and the publish histogram records it', async ({ request }) => {
    const trigger = unique('e2e-juice-early-import');
    // `early_import_probe` is only ever enqueued through this endpoint, so the
    // series below moves by exactly this spec's enqueues. Read it first: on a
    // stack that already ran the suite the counter isn't at zero.
    const labels = {
      django_q2_func: 'tasks_app.tasks.early_import_probe',
      messaging_destination_name: 'juice-cluster',
      status: 'success',
    };
    const before = await fetchPrometheusUntil(() => true);
    const samplesBefore = countMatching(before, PUBLISH_HISTOGRAM_COUNT, labels);
    const sumBefore = countMatching(before, PUBLISH_HISTOGRAM_SUM, labels);

    const enqueue = await enqueueEarlyImport(request, {
      task: 'early_import_probe',
      trigger_span: trigger,
      args: ['hello'],
    });

    // HTTP root + producer + broker-insert + consumer = 4 spans.
    const trace = await fetchTraceWhenReady(enqueue.trace_id, 4);

    const http = spanByOperation(trace, trigger);
    const producer = spanByOperation(trace, 'async_task/tasks_app.tasks.early_import_probe');
    const consumer = spanByOperation(trace, 'run/tasks_app.tasks.early_import_probe');
    const brokerInsert = spanByOperation(trace, 'broker-insert');

    // One PRODUCER span, with the same attributes as any other enqueue.
    expect(spansByKind(trace, 'producer')).toHaveLength(1);
    expect(parentOf(producer)).toBe(http.spanID);
    expect(parentOf(consumer)).toBe(producer.spanID);
    expect(tag(producer, 'messaging.system')).toBe('django_q2');
    expect(tag(producer, 'messaging.operation.type')).toBe('publish');
    expect(tag(producer, 'messaging.destination.name')).toBe('juice-cluster');
    expect(tag(producer, 'messaging.message.id')).toBe(enqueue.task_id);
    expect(serviceOf(trace, producer)).toBe('juice-web');
    expect(serviceOf(trace, consumer)).toBe('juice-worker');

    // The load-bearing assertion: the span was still the current context while
    // the broker saved the row, and it ended only after that.
    expect(parentOf(brokerInsert)).toBe(producer.spanID);
    expect(producer.startTime).toBeLessThanOrEqual(brokerInsert.startTime);
    expect(producer.startTime + producer.duration).toBeGreaterThanOrEqual(
      brokerInsert.startTime + brokerInsert.duration,
    );

    // And the histogram gained the sample the wrapper could never record for
    // this caller.
    const samples = await fetchPrometheusUntil(
      s => countMatching(s, PUBLISH_HISTOGRAM_COUNT, labels) >= samplesBefore + 1,
    );
    expect(countMatching(samples, PUBLISH_HISTOGRAM_COUNT, labels)).toBe(samplesBefore + 1);
    expect(countMatching(samples, PUBLISH_HISTOGRAM_SUM, labels)).toBeGreaterThan(sumBefore);
  });
});
