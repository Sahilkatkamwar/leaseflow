import type { JobState } from './types.js';

const VALID_TRANSITIONS: Record<JobState, readonly JobState[]> = {
  waiting: ['pending', 'failed'],
  pending: ['active', 'failed'],
  active: ['completed', 'pending', 'stale', 'dlq'],
  stale: ['active', 'dlq'],
  completed: [],
  failed: ['pending'],
  dlq: ['pending'],
};

export function canTransition(from: JobState, to: JobState): boolean {
  return VALID_TRANSITIONS[from].includes(to);
}

export function assertValidTransition(from: JobState, to: JobState): void {
  if (!canTransition(from, to)) {
    throw new Error(`Invalid job state transition: ${from} -> ${to}`);
  }
}

export function getAllowedTransitions(state: JobState): readonly JobState[] {
  return VALID_TRANSITIONS[state];
}
