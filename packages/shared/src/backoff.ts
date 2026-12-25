export interface BackoffOptions {
  baseDelayMs?: number;
  maxDelayMs?: number;
  jitterRatio?: number;
  random?: () => number;
}

/**
 * Computes exponential backoff with equal jitter so retries spread out
 * without collapsing to zero delay under contention.
 */
export function calculateRetryDelayMs(
  attempt: number,
  options: BackoffOptions = {},
): number {
  const baseDelayMs = Math.max(0, options.baseDelayMs ?? 500);
  const maxDelayMs = Math.max(baseDelayMs, options.maxDelayMs ?? 30_000);
  const jitterRatio = Math.min(1, Math.max(0, options.jitterRatio ?? 0.5));
  const random = options.random ?? Math.random;

  if (baseDelayMs === 0) {
    return 0;
  }

  const exponent = Math.max(0, attempt - 1);
  const exponential = Math.min(maxDelayMs, baseDelayMs * Math.pow(2, exponent));
  const fixedFloor = exponential * (1 - jitterRatio);
  const jitterSpan = exponential * jitterRatio;

  return Math.round(fixedFloor + random() * jitterSpan);
}
