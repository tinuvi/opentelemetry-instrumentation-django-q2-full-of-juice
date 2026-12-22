import { APIRequestContext, expect } from '@playwright/test';

import { unique } from './data';
import {
  enqueueTask,
  fetchTraceWhenReady,
  isDatabaseSpan,
  JaegerSpan,
  JaegerTrace,
  parentOf,
  rootStatements,
  spanByOperation,
  tag,
} from './jaeger';

function statementsUnder(trace: JaegerTrace, parent: JaegerSpan): string[] {
  return trace.spans
    .filter(span => isDatabaseSpan(span) && parentOf(span) === parent.spanID)
    .map(span => String(tag(span, 'db.statement')));
}

/**
 * The worker of both stacks runs with a database instrumentation. Its queries
 * must reach Jaeger when they belong to a task, and only then.
 */
export async function expectQuietCluster(request: APIRequestContext, workerService: string): Promise<void> {
  // The broker's INSERT of a task enqueued by another one, under its PRODUCER.
  const cascade = await enqueueTask(request, {
    task: 'cascade_two',
    trigger_span: unique('e2e-routine-cascade'),
    args: ['hello'],
  });
  const cascadeTrace = await fetchTraceWhenReady(cascade.trace_id, 5);
  const producer = spanByOperation(cascadeTrace, 'async_task/tasks_app.tasks.noop');
  expect(statementsUnder(cascadeTrace, producer)).toEqual([expect.stringMatching(/^INSERT INTO "django_q_ormq"/)]);

  // A task's own query, on a table whose queries are hidden outside a task.
  const count = await enqueueTask(request, {
    task: 'count_results',
    trigger_span: unique('e2e-routine-count'),
  });
  const countTrace = await fetchTraceWhenReady(count.trace_id, 3);
  const consumer = spanByOperation(countTrace, 'run/tasks_app.tasks.count_results');
  expect(statementsUnder(countTrace, consumer)).toEqual([expect.stringMatching(/^SELECT .*"django_q_task"/)]);

  // Time for the cluster to save both results and to poll the empty queue some
  // more. Nothing it did on its own since the first task may be there. The start
  // comes from the trace, so that no other clock takes part.
  await new Promise(resolve => setTimeout(resolve, 3_000));
  const start = Math.min(...cascadeTrace.spans.map(span => span.startTime));
  expect(await rootStatements(workerService, start)).toEqual([]);
}
