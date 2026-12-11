import { randomUUID } from 'node:crypto';
import { afterEach, describe, expect, it } from 'vitest';
import { ValkeyStreamsPubSub } from './index';

const VALKEY_URL = process.env.VALKEY_URL ?? 'valkey://localhost:6381';

describe('ValkeyStreamsPubSub stream nack backoff', () => {
  let pubsubs: ValkeyStreamsPubSub[] = [];

  afterEach(async () => {
    await Promise.all(pubsubs.map(p => p.close()));
    pubsubs = [];
  });

  it('backs off exponentially between capped consumer-group redeliveries', async () => {
    const ps = new ValkeyStreamsPubSub({
      url: VALKEY_URL,
      keyPrefix: `nack-backoff-${randomUUID()}`,
      blockMs: 20,
    });
    pubsubs.push(ps);

    const deliveries: number[] = [];
    let done!: () => void;
    const finished = new Promise<void>(resolve => {
      done = resolve;
    });

    await ps.subscribe(
      'workflows',
      async (_event, ack, nack) => {
        deliveries.push(performance.now());
        if (deliveries.length < 4) await nack?.();
        else {
          await ack?.();
          done();
        }
      },
      { group: 'workers' },
    );

    await ps.publish('workflows', { type: 'workflow.step.run', runId: 'run-1', data: {} });
    await finished;

    for (const [index, previous] of deliveries.slice(0, -1).entries()) {
      const delay = Math.min(1_000, 50 * 2 ** index);
      expect(deliveries[index + 1]! - previous).toBeGreaterThanOrEqual(delay * 0.75 - 5);
    }
  });
});
