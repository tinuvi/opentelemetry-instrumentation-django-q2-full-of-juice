import { expect, test } from '@playwright/test';

import { unique } from '../helpers/data';
import {
  enqueueEarlyImport,
  enqueueTask,
  fetchTraceWhenReady,
  parentOf,
  serviceOf,
  spanByOperation,
  spansByKind,
  tag,
} from '../helpers/jaeger';
import { countMatching, fetchPrometheusUntil } from '../helpers/prometheus';

const PUBLISH_HISTOGRAM_COUNT = 'django_q2_publish_duration_seconds_count';

// What this pins on upstream `django-q2`
// =====================================
// The PRODUCER span is opened by a wrapper around `django_q.tasks.async_task`.
// A module that ran `from django_q.tasks import async_task` before
// `instrument()` holds the function underneath, and upstream has no signal
// that marks the end of a publish. For that caller the instrumentor falls back
// to a span opened and ended inside `pre_enqueue`: the trace keeps its shape,
// but the span is over before the broker call starts, and nothing records
// `django_q2.publish.duration` for the call.
//
// `/api/enqueue-early-import/` enqueues through such a reference and opens a
// `broker-insert` span while the queue row is saved. Where that span hangs is
// the observable difference: here, beside the PRODUCER span. The juice project
// runs the same request against the fork, whose `post_enqueue` signal lifts
// the limitation (playwright/tests-juice/early-import.spec.ts).
test.describe('async_task imported before instrument() — upstream fallback', () => {
  test('trace keeps its shape, but the PRODUCER span ends before the broker call', async ({ request }) => {
    const trigger = unique('e2e-early-import');
    // Only this spec enqueues `early_import_witness`. Read its series first:
    // on a stack that already ran the suite the counter isn't at zero.
    const witness = { django_q2_func: 'tasks_app.tasks.early_import_witness', status: 'success' };
    const witnessedBefore = countMatching(await fetchPrometheusUntil(() => true), PUBLISH_HISTOGRAM_COUNT, witness);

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

    // The fallback keeps the trace intact: HTTP → PRODUCER → CONSUMER.
    expect(spansByKind(trace, 'producer')).toHaveLength(1);
    expect(parentOf(producer)).toBe(http.spanID);
    expect(parentOf(consumer)).toBe(producer.spanID);
    expect(tag(producer, 'messaging.message.id')).toBe(enqueue.task_id);
    expect(serviceOf(trace, producer)).toBe('sample-web');
    expect(serviceOf(trace, consumer)).toBe('sample-worker');

    // The limitation: the PRODUCER span was already over when the row was
    // saved, so the insert hangs off the HTTP span instead.
    expect(parentOf(brokerInsert)).toBe(http.spanID);
    expect(producer.startTime + producer.duration).toBeLessThanOrEqual(brokerInsert.startTime);

    // No publish sample either. An absence needs a witness: a second enqueue,
    // made after the first by the same web process and through the wrapper,
    // does record a sample. Once that one has reached the metrics backend, so
    // has everything the process recorded before it. `early_import_probe` is
    // only ever enqueued through the endpoint above, and the juice stack
    // (same collector) reports under its own cluster name.
    await enqueueTask(request, {
      task: 'early_import_witness',
      trigger_span: unique('e2e-early-import-witness'),
      args: ['hello'],
    });
    const samples = await fetchPrometheusUntil(
      s => countMatching(s, PUBLISH_HISTOGRAM_COUNT, witness) >= witnessedBefore + 1,
    );
    const probe = { django_q2_func: 'tasks_app.tasks.early_import_probe' };
    for (const destination of ['sample-cluster', 'default']) {
      expect(
        countMatching(samples, PUBLISH_HISTOGRAM_COUNT, { ...probe, messaging_destination_name: destination }),
      ).toBe(0);
    }
  });
});
