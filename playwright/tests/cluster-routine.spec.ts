import { test } from '@playwright/test';

import { expectQuietCluster } from '../helpers/routine';

// A cluster polls its queue several times per second, looks for due schedules
// and keeps the books of each task. With a database instrumentation every one
// of those queries would be a trace of its own.
test.describe('cluster routine — the cluster is quiet about itself', () => {
  test('only the queries that belong to a task have a span', async ({ request }) => {
    await expectQuietCluster(request, 'sample-worker');
  });
});
