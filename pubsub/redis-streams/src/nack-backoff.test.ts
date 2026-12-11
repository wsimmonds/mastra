import { randomUUID } from 'node:crypto';
import { createServer } from 'node:http';
import type { AddressInfo } from 'node:net';
import type { Event } from '@mastra/core/events';
import { Mastra } from '@mastra/core/mastra';
import { InMemoryStore } from '@mastra/core/storage';
import { OrchestrationWorker } from '@mastra/core/worker';
import { createStep, createWorkflow } from '@mastra/core/workflows/evented';
import { afterEach, describe, expect, it } from 'vitest';
import { z } from 'zod';
import { REDIS_URL } from '../test-fixtures/harness';
import { RedisStreamsPubSub } from './index';

describe('RedisStreamsPubSub stream nack backoff', () => {
  let pubsubs: RedisStreamsPubSub[] = [];

  afterEach(async () => {
    await Promise.all(pubsubs.map(p => p.close()));
    pubsubs = [];
  });

  it('backs off between capped workflow.step.run redeliveries so a brief 90ms API blip recovers', async () => {
    let healthyAt = 0;
    let httpHits = 0;
    const apiServer = createServer((req, res) => {
      httpHits += 1;
      if (performance.now() < healthyAt) {
        res.writeHead(503, { 'content-type': 'text/plain' });
        res.end('upstream rolling');
        return;
      }
      let raw = '';
      req.on('data', chunk => {
        raw += chunk;
      });
      req.on('end', () => {
        const body = JSON.parse(raw) as { input?: string };
        res.writeHead(200, { 'content-type': 'application/json' });
        res.end(
          JSON.stringify({
            status: 'success',
            output: `processed:${body.input ?? ''}`,
            startedAt: Date.now(),
            endedAt: Date.now(),
          }),
        );
      });
    });

    const port = await new Promise<number>(resolve => {
      apiServer.listen(0, '127.0.0.1', () => resolve((apiServer.address() as AddressInfo).port));
    });
    const prevUrl = process.env.MASTRA_STEP_EXECUTION_URL;
    process.env.MASTRA_STEP_EXECUTION_URL = `http://127.0.0.1:${port}`;

    const pubsub = new RedisStreamsPubSub({
      url: REDIS_URL,
      keyPrefix: `nack-blip-${randomUUID()}`,
      blockMs: 30,
    });
    pubsubs.push(pubsub);

    const workflow = createWorkflow({ id: 'remote-blip', inputSchema: z.string(), outputSchema: z.string() })
      .then(
        createStep({
          id: 'delegate',
          inputSchema: z.string(),
          outputSchema: z.string(),
          execute: async ({ inputData }) => `local:${inputData}`,
        }),
      )
      .commit();

    const mastra = new Mastra({
      workflows: { workflow },
      storage: new InMemoryStore(),
      pubsub,
      workers: [new OrchestrationWorker()],
      logger: false,
    });

    try {
      await mastra.startWorkers();
      const run = await mastra.getWorkflow('workflow').createRun();
      healthyAt = performance.now() + 90;
      const outcome = await run.start({ inputData: 'hello' });
      expect(outcome).toMatchObject({ status: 'success', result: 'processed:hello' });
      expect(httpHits).toBeGreaterThanOrEqual(2);
      expect(httpHits).toBeLessThanOrEqual(3);
    } finally {
      if (prevUrl === undefined) delete process.env.MASTRA_STEP_EXECUTION_URL;
      else process.env.MASTRA_STEP_EXECUTION_URL = prevUrl;
      await mastra.stopWorkers();
      await new Promise<void>(resolve => apiServer.close(() => resolve()));
    }
  });

  it('wakes a pending nack backoff immediately on close() and hands the retry to a sibling consumer', async () => {
    const keyPrefix = `nack-close-${randomUUID()}`;
    const a = new RedisStreamsPubSub({ url: REDIS_URL, keyPrefix, blockMs: 50, maxDeliveryAttempts: 10 });
    const b = new RedisStreamsPubSub({ url: REDIS_URL, keyPrefix, blockMs: 30, maxDeliveryAttempts: 10 });
    pubsubs.push(a, b);

    let enteredNack!: () => void;
    const nackStarted = new Promise<void>(resolve => {
      enteredNack = resolve;
    });

    await a.subscribe(
      'workflows',
      async (_event, _ack, nack) => {
        const p = nack?.();
        enteredNack();
        await p;
      },
      { group: 'workers' },
    );

    await a.publish('workflows', { type: 'workflow.step.run', runId: 'run-handoff', deliveryAttempt: 6, data: {} });
    await nackStarted;

    const closeStart = performance.now();
    await a.close();
    // attempt=6 sleeps 750-1000ms unless woken immediately by close()
    expect(performance.now() - closeStart).toBeLessThan(400);

    let redelivered!: (event: Event) => void;
    const gotRedelivery = new Promise<Event>(resolve => {
      redelivered = resolve;
    });
    await b.subscribe(
      'workflows',
      async (event, ack) => {
        await ack?.();
        redelivered(event);
      },
      { group: 'workers' },
    );

    expect((await gotRedelivery).deliveryAttempt).toBe(7);
  }, 10_000);
});
