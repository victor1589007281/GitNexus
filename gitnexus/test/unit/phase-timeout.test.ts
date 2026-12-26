/**
 * Opt-in per-phase wall-clock cap (GITNEXUS_PHASE_TIMEOUT_MS /
 * GITNEXUS_PHASE_TIMEOUTS). Uncapped by default: with nothing configured the
 * runner must await the phase promise itself, with no timer and no race.
 */
import { afterEach, describe, expect, it } from 'vitest';
import {
  PhaseTimeoutError,
  resolvePhaseTimeoutMs,
  withPhaseTimeout,
} from '../../src/core/ingestion/utils/phase-timeout.js';
import { runPipeline } from '../../src/core/ingestion/pipeline-phases/runner.js';
import type {
  PipelineContext,
  PipelinePhase,
} from '../../src/core/ingestion/pipeline-phases/types.js';
import { createKnowledgeGraph } from '../../src/core/graph/graph.js';

const savedEnv = {
  ms: process.env.GITNEXUS_PHASE_TIMEOUT_MS,
  list: process.env.GITNEXUS_PHASE_TIMEOUTS,
};

afterEach(() => {
  if (savedEnv.ms === undefined) delete process.env.GITNEXUS_PHASE_TIMEOUT_MS;
  else process.env.GITNEXUS_PHASE_TIMEOUT_MS = savedEnv.ms;
  if (savedEnv.list === undefined) delete process.env.GITNEXUS_PHASE_TIMEOUTS;
  else process.env.GITNEXUS_PHASE_TIMEOUTS = savedEnv.list;
});

describe('resolvePhaseTimeoutMs', () => {
  it('is undefined when nothing is configured', () => {
    expect(resolvePhaseTimeoutMs('parse', {})).toBeUndefined();
    expect(resolvePhaseTimeoutMs('parse', { GITNEXUS_PHASE_TIMEOUT_MS: '  ' })).toBeUndefined();
  });

  it('reads the global cap and lets a per-phase entry override it', () => {
    const env = {
      GITNEXUS_PHASE_TIMEOUT_MS: '1800000',
      GITNEXUS_PHASE_TIMEOUTS: 'parse:600000, scope-resolution:1200000',
    };
    expect(resolvePhaseTimeoutMs('parse', env)).toBe(600_000);
    expect(resolvePhaseTimeoutMs('scope-resolution', env)).toBe(1_200_000);
    expect(resolvePhaseTimeoutMs('communities', env)).toBe(1_800_000);
  });

  it('treats 0 and malformed entries as uncapped / skipped', () => {
    const env = { GITNEXUS_PHASE_TIMEOUT_MS: '900000', GITNEXUS_PHASE_TIMEOUTS: 'parse:0,bad,no-ms:x' };
    expect(resolvePhaseTimeoutMs('parse', env)).toBeUndefined();
    expect(resolvePhaseTimeoutMs('communities', env)).toBe(900_000);
  });
});

describe('withPhaseTimeout', () => {
  it('passes the promise through untouched when uncapped', async () => {
    const work = Promise.resolve('ok');
    expect(withPhaseTimeout(work, undefined, 'parse')).toBe(work);
    await expect(work).resolves.toBe('ok');
  });

  it('rejects with PhaseTimeoutError once the cap elapses', async () => {
    const stalled = new Promise<never>(() => {});
    await expect(withPhaseTimeout(stalled, 10, 'parse')).rejects.toBeInstanceOf(PhaseTimeoutError);
  });

  it('resolves the phase value when it wins the race', async () => {
    await expect(withPhaseTimeout(Promise.resolve(7), 5_000, 'parse')).resolves.toBe(7);
  });
});

describe('runner phase cap', () => {
  const makeCtx = (): PipelineContext => ({
    repoPath: '/tmp/does-not-matter',
    graph: createKnowledgeGraph(),
    onProgress: () => {},
    pipelineStart: Date.now(),
  });

  const stallingPhase = (): PipelinePhase => ({
    name: 'parse',
    deps: [],
    execute: () => new Promise<never>(() => {}),
  });

  it('leaves an uncapped stalling phase alone (no timer, no race)', async () => {
    const pending = runPipeline([stallingPhase()], makeCtx());
    const settled = await Promise.race([
      pending.then(() => 'resolved'),
      new Promise((resolve) => setTimeout(() => resolve('still-pending'), 30)),
    ]);
    expect(settled).toBe('still-pending');
    // Nothing to clean up: the run is still pending and the test ends here.
  });

  it('fails the phase through the normal error path when the cap expires', async () => {
    process.env.GITNEXUS_PHASE_TIMEOUTS = 'parse:10';
    await expect(runPipeline([stallingPhase()], makeCtx())).rejects.toThrow(
      /Phase 'parse' exceeded its 10ms wall-clock cap/,
    );
  });
});
