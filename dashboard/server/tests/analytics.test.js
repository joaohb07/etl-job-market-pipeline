/**
 * @fileoverview Integration tests for the DuckDB Parquet Analytics API and
 * observability endpoints using Node's native test runner.
 * Automatically seeds temporary Parquet and telemetry fixtures if repository-level
 * data/ and metrics/ directories are absent (such as on clean CI runners).
 */

import { describe, it, before, after } from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { DuckDBInstance } from '@duckdb/node-api';
import { createApp } from '../src/index.js';

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const repoRoot = path.resolve(__dirname, '../../..');

/**
 * Generates minimal Hive-partitioned Gold/Silver Parquet datasets and last_run.json
 * in a temporary directory so integration tests run deterministically in CI.
 */
async function createTempFixtures() {
  const baseDir = fs.mkdtempSync(path.join(os.tmpdir(), 'duckdb-ci-fixtures-'));
  const dataDir = path.join(baseDir, 'data');
  const metricsDir = path.join(baseDir, 'metrics');
  const runTs = '2026-11-28T12-00-00';

  const sourceSummaryDir = path.join(dataDir, 'gold', 'source_summary', `run_timestamp=${runTs}`);
  const topSkillsDir = path.join(dataDir, 'gold', 'top_skills', `run_timestamp=${runTs}`);
  const silverDir = path.join(dataDir, 'silver', 'jobs', `run_timestamp=${runTs}`, 'source=remotive');

  fs.mkdirSync(sourceSummaryDir, { recursive: true });
  fs.mkdirSync(topSkillsDir, { recursive: true });
  fs.mkdirSync(silverDir, { recursive: true });
  fs.mkdirSync(metricsDir, { recursive: true });

  const instance = await DuckDBInstance.create(':memory:');
  const conn = await instance.connect();

  try {
    await conn.run(`
      COPY (
        SELECT
          'remotive' AS source,
          2::BIGINT AS total_jobs,
          1::BIGINT AS remote_jobs,
          50.0::DOUBLE AS remote_share_pct,
          80000.0::DOUBLE AS avg_salary_min_eur,
          110000.0::DOUBLE AS avg_salary_max_eur
      ) TO '${path.join(sourceSummaryDir, 'part-0.parquet').replace(/'/g, "''")}' (FORMAT PARQUET);
    `);

    await conn.run(`
      COPY (
        SELECT 'python' AS skill, 2::BIGINT AS job_count
        UNION ALL
        SELECT 'typescript' AS skill, 1::BIGINT AS job_count
      ) TO '${path.join(topSkillsDir, 'part-0.parquet').replace(/'/g, "''")}' (FORMAT PARQUET);
    `);

    await conn.run(`
      COPY (
        SELECT
          'job-1' AS job_id,
          'Senior Data Engineer' AS title,
          'Acme Data' AS company,
          'Remote - Europe' AS location,
          true AS is_remote,
          80000.0::DOUBLE AS salary_min_eur,
          110000.0::DOUBLE AS salary_max_eur,
          '€80k - €110k' AS salary_raw,
          ['python', 'spark'] AS skills,
          'https://example.com/jobs/1' AS url,
          '2026-11-28T10:00:00Z' AS published_at
        UNION ALL
        SELECT
          'job-2' AS job_id,
          'Full Stack Developer' AS title,
          'WebCorp' AS company,
          'Berlin' AS location,
          false AS is_remote,
          65000.0::DOUBLE AS salary_min_eur,
          85000.0::DOUBLE AS salary_max_eur,
          '€65k - €85k' AS salary_raw,
          ['python', 'typescript'] AS skills,
          'https://example.com/jobs/2' AS url,
          '2026-11-28T11:00:00Z' AS published_at
      ) TO '${path.join(silverDir, 'part-0.parquet').replace(/'/g, "''")}' (FORMAT PARQUET);
    `);
  } finally {
    conn.closeSync();
  }

  const metricsPath = path.join(metricsDir, 'last_run.json');
  fs.writeFileSync(
    metricsPath,
    JSON.stringify({
      status: 'SUCCESS',
      run_timestamp: runTs,
      total_pipeline_duration_ms: 12345,
      silver: { rows_valid: 2, rows_dropped: 0, duplicates_removed: 0 },
    }),
    'utf8'
  );

  return { baseDir, dataDir, metricsPath };
}

describe('DuckDB Parquet Analytics API', () => {
  let server;
  let baseUrl;
  let tempFixtureRoot = null;

  before(async () => {
    const repoGoldDir = path.join(repoRoot, 'data', 'gold');
    const repoMetricsPath = path.join(repoRoot, 'metrics', 'last_run.json');
    const hasLocalData = fs.existsSync(repoGoldDir) && fs.existsSync(repoMetricsPath);

    let dataDir = path.join(repoRoot, 'data');
    let metricsPath = repoMetricsPath;

    if (!hasLocalData) {
      const fixtures = await createTempFixtures();
      tempFixtureRoot = fixtures.baseDir;
      dataDir = fixtures.dataDir;
      metricsPath = fixtures.metricsPath;
    }

    const app = createApp({
      dataDir,
      metricsPath,
      notifierUrl: 'http://127.0.0.1:59999',
    });

    await new Promise((resolve) => {
      server = app.listen(0, '127.0.0.1', () => {
        baseUrl = `http://127.0.0.1:${server.address().port}`;
        resolve();
      });
    });
  });

  after(async () => {
    await new Promise((resolve) => server.close(resolve));
    if (tempFixtureRoot) {
      fs.rmSync(tempFixtureRoot, { recursive: true, force: true });
    }
  });

  it('GET /api/analytics/overview reads Gold Parquet tables (KPIs, sources, topSkills)', async () => {
    const res = await fetch(`${baseUrl}/api/analytics/overview`);
    const body = await res.json();

    assert.equal(res.status, 200);
    assert.equal(body.available, true);
    assert.ok(body.kpis.totalJobs > 0);
    assert.ok(Array.isArray(body.sources));
    assert.ok(body.sources.length >= 1);
    assert.ok(Array.isArray(body.topSkills));
    assert.ok(body.topSkills.length >= 1);
  });

  it('GET /api/jobs queries and filters Silver Parquet jobs', async () => {
    const res = await fetch(`${baseUrl}/api/jobs?remote=true&limit=5`);
    const body = await res.json();

    assert.equal(res.status, 200);
    assert.ok(body.total > 0);
    assert.ok(body.jobs.length <= 5);
    assert.equal(body.jobs[0].isRemote, true);
  });

  it('GET /api/observability returns ETL last_run.json telemetry', async () => {
    const res = await fetch(`${baseUrl}/api/observability`);
    const body = await res.json();

    assert.equal(res.status, 200);
    assert.equal(body.etl.status, 'SUCCESS');
    assert.ok(body.etl.silver.rows_valid > 0);
  });

  it('reads and updates pipeline schedule config via GET and PUT /api/schedule', async () => {
    const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'dash-sched-'));
    const schedulePath = path.join(tmpDir, 'schedule_config.json');
    const schedApp = createApp({ dataDir: tmpDir, schedulePath });

    const schedServer = await new Promise((resolve) => {
      const s = schedApp.listen(0, '127.0.0.1', () => resolve(s));
    });
    const schedUrl = `http://127.0.0.1:${schedServer.address().port}`;

    try {
      const initialRes = await fetch(`${schedUrl}/api/schedule`);
      const initialBody = await initialRes.json();
      assert.equal(initialRes.status, 200);
      assert.equal(initialBody.mode, 'scheduled');

      const badRes = await fetch(`${schedUrl}/api/schedule`, {
        method: 'PUT',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ mode: 'scheduled', intervalSeconds: 42 }),
      });
      assert.equal(badRes.status, 400);

      const updatedRes = await fetch(`${schedUrl}/api/schedule`, {
        method: 'PUT',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ mode: 'paused', intervalSeconds: 43200 }),
      });
      const updatedBody = await updatedRes.json();
      assert.equal(updatedRes.status, 200);
      assert.equal(updatedBody.mode, 'paused');
      assert.equal(updatedBody.intervalSeconds, 43200);
    } finally {
      await new Promise((resolve) => schedServer.close(resolve));
      fs.rmSync(tmpDir, { recursive: true, force: true });
    }
  });
});