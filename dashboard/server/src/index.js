/**
 * @fileoverview Express analytics API and static SPA server for the Job Market Dashboard.
 * Bridges DuckDB Parquet queries, ETL JSON telemetry, RabbitMQ worker health, and the React UI.
 */

import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import express from 'express';
import { getOverviewAnalytics, querySilverJobs } from './parquetReader.js';

const __dirname = path.dirname(fileURLToPath(import.meta.url));

/**
 * Creates and configures the Express application serving analytics endpoints and static frontend assets.
 *
 * @param {object} [options={}] - Dependency and path configuration overrides (injectable for testing).
 * @param {string} [options.dataDir] - Shared Data Lake volume path.
 * @param {string} [options.metricsPath] - Path to the ETL ``last_run.json`` telemetry artifact.
 * @param {string} [options.notifierUrl] - Internal base URL of the Notification Service.
 * @param {string} [options.staticDir] - Built Vite frontend directory (``client/dist``).
 * @returns {import('express').Express} Configured Express application.
 */
export function createApp({
  dataDir = process.env.DATA_DIR || '/app/data',
  metricsPath = process.env.METRICS_PATH || '/app/metrics/last_run.json',
  notifierUrl = process.env.NOTIFIER_URL || 'http://notification-service:4000',
  staticDir = path.join(__dirname, '../../client/dist'),
} = {}) {
  const app = express();
  app.use(express.json());

  // Container healthcheck endpoint
  app.get('/api/health', (_req, res) => {
    res.json({
      service: 'job-market-dashboard',
      status: 'healthy',
      timestamp: new Date().toISOString(),
    });
  });

  // 1. Gold Analytics: headline KPIs, source breakdown, and top 15 skills
  app.get('/api/analytics/overview', async (_req, res) => {
    try {
      const overview = await getOverviewAnalytics(dataDir);
      res.json(overview);
    } catch (err) {
      console.error('[dashboard-api] Error reading Gold parquet:', err);
      res.status(500).json({ error: 'Failed to query Gold Parquet datasets' });
    }
  });

  // 2. Silver Jobs Explorer: full-text search, source/skill/remote filtering, and pagination
  app.get('/api/jobs', async (req, res) => {
    try {
      const result = await querySilverJobs(
        {
          search: req.query.search || '',
          source: req.query.source || '',
          skill: req.query.skill || '',
          remoteOnly: req.query.remote === 'true',
          limit: req.query.limit || 20,
          offset: req.query.offset || 0,
        },
        dataDir
      );
      res.json(result);
    } catch (err) {
      console.error('[dashboard-api] Error querying Silver parquet:', err);
      res.status(500).json({ error: 'Failed to query Silver jobs Parquet' });
    }
  });

  // 3. Unified Observability: aggregates ETL last_run.json metrics with live RabbitMQ worker status
  app.get('/api/observability', async (_req, res) => {
    let etlMetrics = null;
    try {
      if (fs.existsSync(metricsPath)) {
        etlMetrics = JSON.parse(fs.readFileSync(metricsPath, 'utf8'));
      }
    } catch {
      etlMetrics = null;
    }

    // Bound upstream HTTP polling with a 2s AbortController so a degraded notifier never stalls the UI
    let eventBus = { available: false };
    try {
      const controller = new AbortController();
      const timer = setTimeout(() => controller.abort(), 2000);
      const [healthRes, historyRes] = await Promise.all([
        fetch(`${notifierUrl}/health`, { signal: controller.signal }),
        fetch(`${notifierUrl}/events/history`, { signal: controller.signal }),
      ]);
      clearTimeout(timer);

      if (healthRes.ok && historyRes.ok) {
        const health = await healthRes.json();
        const history = await historyRes.json();
        eventBus = {
          available: true,
          brokerConnected: health.brokerConnected,
          stats: history.stats,
        };
      }
    } catch {
      eventBus = { available: false };
    }

    res.json({
      etl: etlMetrics,
      eventBus,
    });
  });

  // Serve compiled Vite SPA assets and fall back to index.html for client-side routing
  if (fs.existsSync(staticDir)) {
    app.use(express.static(staticDir));
    app.get('*', (_req, res) => {
      res.sendFile(path.join(staticDir, 'index.html'));
    });
  }

  return app;
}

// Start HTTP server only when executed directly as the main module
if (process.argv[1] === fileURLToPath(import.meta.url)) {
  const PORT = process.env.PORT || 3000;
  const app = createApp();
  app.listen(PORT, () => {
    console.log(`[job-market-dashboard] Analytics API & UI listening on port ${PORT}`);
  });
}