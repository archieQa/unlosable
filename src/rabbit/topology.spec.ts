import { DLQ, nextHop, retryQueue } from './topology';

describe('nextHop (retry policy)', () => {
  const delays = [1000, 5000, 25000];
  it('sends early failures to the matching TTL retry queue', () => {
    expect(nextHop(0, delays)).toEqual({ queue: retryQueue(0), dead: false });
    expect(nextHop(2, delays)).toEqual({ queue: retryQueue(2), dead: false });
  });
  it('dead-letters once every delay is used up', () => {
    expect(nextHop(3, delays)).toEqual({ queue: DLQ, dead: true });
    expect(nextHop(9, delays)).toEqual({ queue: DLQ, dead: true });
  });
});
