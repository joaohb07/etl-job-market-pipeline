/**
 * @fileoverview Express analytics API and static SPA server for the Job Market Dashboard.
 * Bridges DuckDB Parquet queries, ETL JSON telemetry, RabbitMQ in-app notifications,
 * dynamic pipeline schedule configuration, and the React UI.
 */

import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import express from 'express';
import { getOverviewAnalytics, querySilverJobs } from './parquetReader.js';

const __dirname = path.dirname(fileURLToPath(import.meta.url));

const ALLOWED_INTERVALS = new Set([3600, 10800, 21600, 43200, 86400]);

/**
 * Reads the persisted pipeline schedule config or falls back to environment defaults.
 *
 * @param {string} schedulePath
 * @returns {{ mode: 'scheduled' | 'paused', intervalSeconds: number, updatedAt: string | null }}
 */
function readScheduleConfig(schedulePath) {
  const defaultMode = process.env.RUN_MODE === 'paused' ? 'paused' : 'scheduled';
  const defaultInterval = Number(process.env.SCHEDULE_INTERVAL_SECONDS || 21600);

  try {
    if (fs.existsSync(schedulePath)) {
      const parsed = JSON.parse(fs.readFileSync(schedulePath, 'utf8'));
      return {
        mode: parsed.mode === 'paused' ? 'paused' : 'scheduled',
        intervalSeconds: Number(parsed.intervalSeconds || defaultInterval),
        updatedAt: parsed.updatedAt || null,
      };
    }
  } catch {
    // Fall back to defaults if file is unreadable
  }

  return {
    mode: defaultMode,
    intervalSeconds: defaultInterval,
    updatedAt: null,
  };
}

/**
 * Creates and configures the Express application serving analytics endpoints and static frontend assets.
 *
 * @param {object} [options={}] - Dependency and path configuration overrides (injectable for testing).
 * @param {string} [options.dataDir] - Shared Data Lake volume path.
 * @param {string} [options.metricsPath] - Path to the ETL ``last_run.json`` telemetry artifact.
 * @param {string} [options.schedulePath] - Path to the shared ``schedule_config.json`` file.
 * @param {string} [options.notifierUrl] - Internal base URL of the Notification Service.
 * @param {string} [options.staticDir] - Built Vite frontend directory (``client/dist``).
 * @returns {import('express').Express} Configured Express application.
 */
export function createApp({
  dataDir = process.env.DATA_DIR || '/app/data',
  metricsPath = process.env.METRICS_PATH || '/app/metrics/last_run.json',
  schedulePath = process.env.SCHEDULE_CONFIG_PATH || '/app/metrics/schedule_config.json',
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

    let eventBus = { available: false, unreadCount: 0 };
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
          unreadCount: health.unreadCount ?? 0,
          stats: history.stats,
        };
      }
    } catch {
      eventBus = { available: false, unreadCount: 0 };
    }

    res.json({
      etl: etlMetrics,
      eventBus,
      schedule: readScheduleConfig(schedulePath),
    });
  });

  // 4. In-App Notifications Proxy (avoids exposing port 4000 behind reverse proxies)
  app.get('/api/notifications', async (_req, res) => {
    try {
      const controller = new AbortController();
      const timer = setTimeout(() => controller.abort(), 2000);
      const upstream = await fetch(`${notifierUrl}/notifications`, {
        signal: controller.signal,
      });
      clearTimeout(timer);

      if (!upstream.ok) {
        return res.status(502).json({ unreadCount: 0, notifications: [] });
      }
      const data = await upstream.json();
      res.json(data);
    } catch {
      res.json({ unreadCount: 0, notifications: [], offline: true });
    }
  });

  app.patch('/api/notifications/read-all', async (_req, res) => {
    try {
      const upstream = await fetch(`${notifierUrl}/notifications/read-all`, {
        method: 'PATCH',
      });
      const data = upstream.ok ? await upstream.json() : { unreadCount: 0 };
      res.json(data);
    } catch {
      res.status(503).json({ error: 'Notification service unavailable' });
    }
  });

  app.delete('/api/notifications', async (_req, res) => {
    try {
      const upstream = await fetch(`${notifierUrl}/notifications`, {
        method: 'DELETE',
      });
      const data = upstream.ok ? await upstream.json() : { unreadCount: 0, notifications: [] };
      res.json(data);
    } catch {
      res.status(503).json({ error: 'Notification service unavailable' });
    }
  });

  // 5. Dynamic ETL Pipeline Schedule Configuration
  app.get('/api/schedule', (_req, res) => {
    res.json(readScheduleConfig(schedulePath));
  });

  app.put('/api/schedule', (req, res) => {
    const { mode, intervalSeconds } = req.body || {};

    if (mode !== 'scheduled' && mode !== 'paused') {
      return res.status(400).json({ error: 'Field "mode" must be "scheduled" or "paused"' });
    }

    const numericInterval = Number(intervalSeconds);
    if (!ALLOWED_INTERVALS.has(numericInterval)) {
      return res.status(400).json({
        error: 'Invalid intervalSeconds. Allowed values: 3600, 10800, 21600, 43200, 86400',
      });
    }

    const updatedConfig = {
      mode,
      intervalSeconds: numericInterval,
      updatedAt: new Date().toISOString(),
    };

    try {
      const dir = path.dirname(schedulePath);
      if (!fs.existsSync(dir)) {
        fs.mkdirSync(dir, { recursive: true });
      }
      const tmpPath = `${schedulePath}.tmp`;
      fs.writeFileSync(tmpPath, JSON.stringify(updatedConfig, null, 2), 'utf8');
      fs.renameSync(tmpPath, schedulePath);
      res.json(updatedConfig);
    } catch (err) {
      console.error('[dashboard-api] Failed to persist schedule config:', err);
      res.status(500).json({ error: 'Failed to save schedule configuration' });
    }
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