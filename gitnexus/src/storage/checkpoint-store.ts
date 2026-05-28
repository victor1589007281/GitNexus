/**
 * Pipeline checkpoint store — phase-level crash recovery.
 *
 * After each pipeline phase completes, the runner persists:
 *   1. A graph snapshot (all nodes + relationships at that point)
 *   2. The phase's output plus any previously completed phase outputs
 *
 * On the next run, if the fingerprint matches, the runner restores the graph
 * and phase results from the last checkpoint and skips already-completed phases.
 *
 * Checkpoints are stored under `.gitnexus/checkpoints/` in the repo storage path.
 * A successful pipeline run clears its checkpoints so they don't accumulate.
 */

import fs from 'fs/promises';
import path from 'path';
import type { KnowledgeGraph } from '../core/graph/types.js';
import type { PhaseResult } from '../core/ingestion/pipeline-phases/types.js';
import type { GraphNode, GraphRelationship } from 'gitnexus-shared';

const CHECKPOINT_DIR = 'checkpoints';
const MANIFEST_FILE = 'manifest.json';
const GRAPH_FILE = 'graph.json';

/**
 * Schema version for checkpoint format. Bump when the serialization shape
 * changes (e.g. new fields in PhaseResult, different Map/Set encoding) so
 * stale checkpoints are auto-invalidated on the next run.
 */
export const CHECKPOINT_SCHEMA_VERSION = 1;

// ── JSON Map/Set round-trip helpers (same contract as parse-cache.ts) ───────

const MAP_TAG = '__$mapEntries$__';
const SET_TAG = '__$setValues$__';

const mapReplacer = (_key: string, value: unknown): unknown => {
  if (value instanceof Map) return { [MAP_TAG]: Array.from(value.entries()) };
  if (value instanceof Set) return { [SET_TAG]: Array.from(value.values()) };
  return value;
};

const mapReviver = (_key: string, value: unknown): unknown => {
  if (value && typeof value === 'object') {
    const v = value as Record<string, unknown>;
    if (Array.isArray(v[MAP_TAG])) return new Map(v[MAP_TAG] as [unknown, unknown][]);
    if (Array.isArray(v[SET_TAG])) return new Set(v[SET_TAG] as unknown[]);
  }
  return value;
};

// ── On-disk shapes ──────────────────────────────────────────────────────────

interface CheckpointManifest {
  fingerprint: string;
  completedPhases: Array<{
    phaseName: string;
    output: unknown;
    durationMs: number;
  }>;
}

interface GraphSnapshot {
  nodes: GraphNode[];
  relationships: GraphRelationship[];
}

// ── Store ───────────────────────────────────────────────────────────────────

export class CheckpointStore {
  private readonly dir: string;
  private readonly fingerprint: string;
  private manifest: CheckpointManifest | null = null;

  constructor(storagePath: string, fingerprint: string) {
    this.dir = path.join(storagePath, CHECKPOINT_DIR);
    this.fingerprint = fingerprint;
  }

  /**
   * Attempt to load a valid checkpoint.
   *
   * Returns `undefined` when:
   *   - no checkpoint directory exists
   *   - the manifest is missing or corrupt
   *   - the stored fingerprint differs from the current run's fingerprint
   *
   * On fingerprint mismatch the checkpoint is auto-cleared so the next
   * save starts fresh.
   */
  async load(): Promise<
    | {
        nodes: GraphNode[];
        relationships: GraphRelationship[];
        results: Map<string, PhaseResult<unknown>>;
      }
    | undefined
  > {
    let manifestRaw: string;
    try {
      manifestRaw = await fs.readFile(path.join(this.dir, MANIFEST_FILE), 'utf-8');
    } catch {
      return undefined;
    }

    let manifest: CheckpointManifest;
    try {
      manifest = JSON.parse(manifestRaw, mapReviver) as CheckpointManifest;
    } catch {
      await this.clear();
      return undefined;
    }

    if (manifest.fingerprint !== this.fingerprint) {
      await this.clear();
      return undefined;
    }

    this.manifest = manifest;

    let graphRaw: string;
    try {
      graphRaw = await fs.readFile(path.join(this.dir, GRAPH_FILE), 'utf-8');
    } catch {
      await this.clear();
      return undefined;
    }

    let graphSnapshot: GraphSnapshot;
    try {
      graphSnapshot = JSON.parse(graphRaw, mapReviver) as GraphSnapshot;
    } catch {
      await this.clear();
      return undefined;
    }

    const results = new Map<string, PhaseResult<unknown>>();
    for (const phase of manifest.completedPhases) {
      results.set(phase.phaseName, {
        phaseName: phase.phaseName,
        output: phase.output,
        durationMs: phase.durationMs,
      });
    }

    return {
      nodes: graphSnapshot.nodes,
      relationships: graphSnapshot.relationships,
      results,
    };
  }

  /**
   * Persist a checkpoint after a phase completes.
   *
   * Writes the full graph snapshot and appends the phase output to the
   * manifest. Uses a temp-directory + rename pattern so a crash during
   * write never leaves a half-written checkpoint.
   */
  /** Threshold above which the graph is too large to JSON.stringify safely. */
  private static readonly MAX_CHECKPOINT_ENTITIES = 400_000;

  async savePhase(
    phaseName: string,
    output: unknown,
    durationMs: number,
    graph: KnowledgeGraph,
  ): Promise<void> {
    const totalEntities = graph.nodeCount + graph.relationshipCount;
    if (totalEntities > CheckpointStore.MAX_CHECKPOINT_ENTITIES) {
      // Graph too large for single JSON.stringify — skip checkpoint rather
      // than crash with "Invalid string length". Fine-grained checkpoints
      // (crossFile level-level, scopeResolution sub-phase) still provide
      // resume coverage for the long-running phases.
      return;
    }

    if (!this.manifest) {
      this.manifest = { fingerprint: this.fingerprint, completedPhases: [] };
    }

    const existingIdx = this.manifest.completedPhases.findIndex((p) => p.phaseName === phaseName);
    if (existingIdx >= 0) {
      this.manifest.completedPhases[existingIdx] = { phaseName, output, durationMs };
    } else {
      this.manifest.completedPhases.push({ phaseName, output, durationMs });
    }

    const graphSnapshot: GraphSnapshot = {
      nodes: graph.nodes,
      relationships: graph.relationships,
    };

    await fs.mkdir(this.dir, { recursive: true });

    const tmpDir = `${this.dir}-tmp`;
    await fs.rm(tmpDir, { recursive: true, force: true });
    await fs.mkdir(tmpDir, { recursive: true });

    try {
      await fs.writeFile(
        path.join(tmpDir, GRAPH_FILE),
        JSON.stringify(graphSnapshot, mapReplacer),
        'utf-8',
      );
      await fs.writeFile(
        path.join(tmpDir, MANIFEST_FILE),
        JSON.stringify(this.manifest, mapReplacer),
        'utf-8',
      );
    } catch (err) {
      await fs.rm(tmpDir, { recursive: true, force: true });
      const reason = err instanceof Error ? err.message : String(err);
      throw new Error(
        `CheckpointStore: failed to write checkpoint for phase '${phaseName}': ${reason}`,
      );
    }

    // Atomically swap the temp directory into place.
    // On Windows the old directory must be removed before renaming; on
    // POSIX rename(2) is atomic. We rm-then-rename for cross-platform
    // consistency, accepting a brief window where no checkpoint exists.
    await fs.rm(this.dir, { recursive: true, force: true });
    await fs.rename(tmpDir, this.dir);
  }

  /** Remove all checkpoint data for this repo. Idempotent. */
  async clear(): Promise<void> {
    try {
      await fs.rm(this.dir, { recursive: true, force: true });
    } catch {
      /* swallow — already absent or permission issue */
    }
    this.manifest = null;
  }
}
