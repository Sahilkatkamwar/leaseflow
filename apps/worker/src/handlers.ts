import type { JobRecord } from '@leaseflow/shared';

export interface HandlerContext {
  workerId: string;
  signal: AbortSignal;
}

export type JobHandler = (
  job: JobRecord,
  ctx: HandlerContext,
) => Promise<Record<string, unknown> | void>;

function abortableDelay(ms: number, signal: AbortSignal): Promise<void> {
  if (ms <= 0) {
    return Promise.resolve();
  }
  return new Promise((resolve, reject) => {
    if (signal.aborted) {
      reject(new Error('Job execution aborted'));
      return;
    }
    const timer = setTimeout(() => {
      signal.removeEventListener('abort', onAbort);
      resolve();
    }, ms);
    const onAbort = () => {
      clearTimeout(timer);
      reject(new Error('Job execution aborted'));
    };
    signal.addEventListener('abort', onAbort, { once: true });
  });
}

async function defaultWorkHandler(
  job: JobRecord,
  ctx: HandlerContext,
): Promise<Record<string, unknown>> {
  const payload = job.payload ?? {};
  const delayMs =
    typeof payload.delayMs === 'number'
      ? Math.max(0, payload.delayMs)
      : 40;

  await abortableDelay(delayMs, ctx.signal);

  if (payload.alwaysFail === true) {
    throw new Error(
      typeof payload.errorMessage === 'string'
        ? payload.errorMessage
        : `Simulated permanent failure on job ${job.type}`,
    );
  }

  if (
    typeof payload.failUntilAttempt === 'number' &&
    job.attempts < payload.failUntilAttempt
  ) {
    throw new Error(
      `Transient failure on attempt ${job.attempts}/${job.maxAttempts}`,
    );
  }

  if (
    typeof payload.failOnWorker === 'string' &&
    payload.failOnWorker === ctx.workerId
  ) {
    throw new Error(`Worker-specific failure on ${ctx.workerId}`);
  }

  return {
    processedBy: ctx.workerId,
    attempt: job.attempts,
    jobType: job.type,
    completedAt: new Date().toISOString(),
  };
}

export class HandlerRegistry {
  private readonly handlers = new Map<string, JobHandler>();

  constructor() {
    this.register('payment.capture', defaultWorkHandler);
    this.register('email.send', defaultWorkHandler);
    this.register('image.resize', defaultWorkHandler);
    this.register('report.build', defaultWorkHandler);
    this.register('chaos.fail', defaultWorkHandler);
    this.register('order.validate', defaultWorkHandler);
    this.register('inventory.reserve', defaultWorkHandler);
    this.register('invoice.generate', defaultWorkHandler);
    this.register('warehouse.notify', defaultWorkHandler);
    this.register('etl.extract', defaultWorkHandler);
    this.register('etl.transform', defaultWorkHandler);
    this.register('etl.load', defaultWorkHandler);
    this.register('noop', defaultWorkHandler);
  }

  register(type: string, handler: JobHandler): void {
    this.handlers.set(type, handler);
  }

  resolve(type: string): JobHandler {
    return this.handlers.get(type) ?? defaultWorkHandler;
  }
}
