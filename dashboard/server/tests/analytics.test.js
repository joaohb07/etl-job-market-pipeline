/**
 * @fileoverview Integration tests for the DuckDB Parquet Analytics API and
 * observability endpoints using Node's native test runner.
 */

import { describe, it, before, after } from 'node:test';
import assert from 'node:assert/strict';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { createApp } from '../src/index.js';
import fs from 'node:fs';
import os from 'node:os';

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const repoRoot = path.resolve(__dirname, '../../..');

describe('DuckDB Parquet Analytics API', () => {
  let server;
  let baseUrl;

  before(async () => {
    // Bind against repository-level data/ and metrics/ fixtures with an unreachable notifier stub
    const app = createApp({
      dataDir: path.join(repoRoot, 'data'),
      metricsPath: path.join(repoRoot, 'metrics', 'last_run.json'),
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