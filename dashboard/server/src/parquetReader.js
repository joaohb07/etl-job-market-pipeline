/**
 * @fileoverview Embedded DuckDB analytical engine for querying Silver and Gold
 * Hive-partitioned Parquet datasets directly from the shared Data Lake volume.
 */

import fs from 'node:fs';
import path from 'node:path';
import { DuckDBInstance } from '@duckdb/node-api';

/** Singleton promise caching the in-memory DuckDB instance across HTTP requests. */
let instancePromise = null;

/**
 * Lazily initializes a shared in-memory DuckDB database instance and opens a fresh
 * per-query connection so concurrent HTTP requests remain isolated.
 *
 * @returns {Promise<import('@duckdb/node-api').DuckDBConnection>}
 */
async function getConnection() {
  if (!instancePromise) {
    instancePromise = DuckDBInstance.create(':memory:');
  }
  const instance = await instancePromise;
  return instance.connect();
}

/**
 * Recursively checks whether a directory contains at least one ``.parquet`` file.
 * Prevents DuckDB ``read_parquet`` glob errors before the first ETL run completes.
 *
 * @param {string} dirPath - Root directory path to inspect.
 * @returns {boolean} True if at least one Parquet file exists under ``dirPath``.
 */
function hasParquetFiles(dirPath) {
  if (!fs.existsSync(dirPath)) return false;
  const entries = fs.readdirSync(dirPath, { withFileTypes: true });
  for (const entry of entries) {
    const full = path.join(dirPath, entry.name);
    if (entry.isDirectory() && hasParquetFiles(full)) return true;
    if (entry.isFile() && entry.name.endsWith('.parquet')) return true;
  }
  return false;
}

/**
 * Recursively converts DuckDB-specific Node API wrapper objects (such as ``BigInt``,
 * ``DuckDBListValue``, and ``DuckDBDateValue``) into plain JSON-serializable primitives.
 *
 * @param {unknown} val - Raw column value returned by ``reader.getRowObjects()``.
 * @returns {unknown} Plain JavaScript primitive, array, or ISO date string.
 */
function normalizeDuckValue(val) {
  if (val === null || val === undefined) return val;
  if (typeof val === 'bigint') return Number(val);
  if (Array.isArray(val)) return val.map(normalizeDuckValue);
  if (typeof val === 'object') {
    // DuckDBListValue / DuckDBArrayValue exposes nested elements via `.items`
    if (Array.isArray(val.items)) {
      return val.items.map(normalizeDuckValue);
    }
    // DuckDBDateValue exposes `.days` as integer days since the Unix epoch (1970-01-01)
    if (typeof val.days === 'number') {
      return new Date(val.days * 86400000).toISOString().slice(0, 10);
    }
  }
  return val;
}

/**
 * Executes a parameterized SQL query against DuckDB and normalizes all returned rows.
 * Uses prepared statements with positional parameters (``$1``, ``$2``, ...) to prevent SQL injection.
 *
 * @param {string} sql - Parameterized DuckDB SQL query string.
 * @param {Array<string | number>} [params=[]] - Positional bind parameters.
 * @returns {Promise<Array<Record<string, unknown>>>} Normalized row objects.
 */
async function runQuery(sql, params = []) {
  const conn = await getConnection();
  try {
    const prepared = await conn.prepare(sql);
    params.forEach((val, idx) => {
      if (typeof val === 'number' && Number.isInteger(val)) {
        prepared.bindInteger(idx + 1, val);
      } else {
        prepared.bindVarchar(idx + 1, String(val));
      }
    });
    const reader = await prepared.runAndReadAll();
    const rows = reader.getRowObjects();
    return rows.map((row) => {
      const clean = {};
      for (const [k, v] of Object.entries(row)) {
        clean[k] = normalizeDuckValue(v);
      }
      return clean;
    });
  } finally {
    // Always release the connection handle after reading to avoid native resource leaks
    conn.closeSync();
  }
}

/**
 * Queries the Gold analytical Parquet tables (``top_skills`` and ``source_summary``)
 * for the latest ``run_timestamp`` partition and computes headline dashboard KPIs.
 *
 * @param {string} [dataDir] - Base Data Lake directory containing ``silver/`` and ``gold/``.
 * @returns {Promise<object>} Overview payload with KPIs, source breakdown, and top 15 skills.
 */
export async function getOverviewAnalytics(dataDir = process.env.DATA_DIR || '/app/data') {
  const goldSkillsDir = path.join(dataDir, 'gold', 'top_skills');
  const goldSummaryDir = path.join(dataDir, 'gold', 'source_summary');

  if (!hasParquetFiles(goldSkillsDir) || !hasParquetFiles(goldSummaryDir)) {
    return {
      available: false,
      latestRunTimestamp: null,
      kpis: { totalJobs: 0, remoteJobs: 0, remoteSharePct: 0, avgSalaryMinEur: null, avgSalaryMaxEur: null },
      sources: [],
      topSkills: [],
    };
  }

  // Normalize Windows backslashes so DuckDB glob patterns remain portable across OSes
  const skillsGlob = path.join(goldSkillsDir, '**', '*.parquet').replace(/\\/g, '/');
  const summaryGlob = path.join(goldSummaryDir, '**', '*.parquet').replace(/\\/g, '/');

  // Resolve the most recent Hive partition (`run_timestamp=...`)
  const latestRows = await runQuery(
    `SELECT CAST(MAX(run_timestamp) AS VARCHAR) AS latest_run_timestamp FROM read_parquet('${summaryGlob}', hive_partitioning = true)`
  );
  const latestRunTimestamp = latestRows[0]?.latest_run_timestamp || null;

  if (!latestRunTimestamp) {
    return { available: false, latestRunTimestamp: null, kpis: {}, sources: [], topSkills: [] };
  }

  const sources = await runQuery(
    `SELECT
       source,
       total_jobs AS totalJobs,
       remote_jobs AS remoteJobs,
       remote_share_pct AS remoteSharePct,
       avg_salary_min_eur AS avgSalaryMinEur,
       avg_salary_max_eur AS avgSalaryMaxEur
     FROM read_parquet('${summaryGlob}', hive_partitioning = true)
     WHERE run_timestamp = $1
     ORDER BY total_jobs DESC`,
    [latestRunTimestamp]
  );

  const topSkills = await runQuery(
    `SELECT
       skill,
       job_count AS jobCount
     FROM read_parquet('${skillsGlob}', hive_partitioning = true)
     WHERE run_timestamp = $1
     ORDER BY job_count DESC, skill ASC
     LIMIT 15`,
    [latestRunTimestamp]
  );

  const totalJobs = sources.reduce((acc, s) => acc + (s.totalJobs || 0), 0);
  const remoteJobs = sources.reduce((acc, s) => acc + (s.remoteJobs || 0), 0);
  const salarySources = sources.filter((s) => s.avgSalaryMinEur !== null && s.avgSalaryMinEur !== undefined);

  const avgSalaryMinEur =
    salarySources.length > 0
      ? Number((salarySources.reduce((a, s) => a + s.avgSalaryMinEur, 0) / salarySources.length).toFixed(2))
      : null;
  const avgSalaryMaxEur =
    salarySources.length > 0
      ? Number((salarySources.reduce((a, s) => a + s.avgSalaryMaxEur, 0) / salarySources.length).toFixed(2))
      : null;

  return {
    available: true,
    latestRunTimestamp,
    kpis: {
      totalJobs,
      remoteJobs,
      remoteSharePct: totalJobs > 0 ? Number(((remoteJobs / totalJobs) * 100).toFixed(1)) : 0,
      avgSalaryMinEur,
      avgSalaryMaxEur,
    },
    sources,
    topSkills,
  };
}

/**
 * Queries and paginates curated job records from the Silver Parquet layer for the latest snapshot.
 * Pushes down text search, source, remote flag, and array skill filters directly into DuckDB SQL.
 *
 * @param {object} [filters={}] - Query filter and pagination parameters.
 * @param {string} [filters.search=''] - Case-insensitive substring matched against title, company, or location.
 * @param {string} [filters.source=''] - Exact source identifier filter (e.g., ``remotive`` or ``arbeitnow``).
 * @param {boolean} [filters.remoteOnly=false] - When true, restricts results to remote positions.
 * @param {string} [filters.skill=''] - Normalized lowercase skill matched via DuckDB ``list_contains``.
 * @param {number} [filters.limit=20] - Page size (clamped between 1 and 100).
 * @param {number} [filters.offset=0] - Zero-based row offset for pagination.
 * @param {string} [dataDir] - Base Data Lake directory containing ``silver/jobs``.
 * @returns {Promise<{ total: number, jobs: Array<Record<string, unknown>> }>}
 */
export async function querySilverJobs(
  { search = '', source = '', remoteOnly = false, skill = '', limit = 20, offset = 0 } = {},
  dataDir = process.env.DATA_DIR || '/app/data'
) {
  const silverDir = path.join(dataDir, 'silver', 'jobs');
  if (!hasParquetFiles(silverDir)) {
    return { total: 0, jobs: [] };
  }

  const silverGlob = path.join(silverDir, '**', '*.parquet').replace(/\\/g, '/');
  const latestRows = await runQuery(
    `SELECT CAST(MAX(run_timestamp) AS VARCHAR) AS latest_run_timestamp FROM read_parquet('${silverGlob}', hive_partitioning = true)`
  );
  const latestRunTimestamp = latestRows[0]?.latest_run_timestamp;
  if (!latestRunTimestamp) {
    return { total: 0, jobs: [] };
  }

  // Dynamically compose parameterized WHERE predicates
  const conditions = ['run_timestamp = $1'];
  const params = [latestRunTimestamp];

  if (source) {
    params.push(source.toLowerCase());
    conditions.push(`LOWER(source) = $${params.length}`);
  }
  if (remoteOnly) {
    conditions.push('is_remote = true');
  }
  if (skill) {
    params.push(skill.toLowerCase());
    conditions.push(`list_contains(skills, $${params.length})`);
  }
  if (search) {
    params.push(`%${search.toLowerCase()}%`);
    const idx = params.length;
    conditions.push(`(LOWER(title) LIKE $${idx} OR LOWER(company) LIKE $${idx} OR LOWER(location) LIKE $${idx})`);
  }

  const whereClause = conditions.join(' AND ');

  const countRows = await runQuery(
    `SELECT COUNT(*) AS total
     FROM read_parquet('${silverGlob}', hive_partitioning = true)
     WHERE ${whereClause}`,
    params
  );
  const total = countRows[0]?.total || 0;

  // Clamp pagination bounds to prevent unbounded memory reads
  const safeLimit = Math.min(100, Math.max(1, Number(limit) || 20));
  const safeOffset = Math.max(0, Number(offset) || 0);

  const jobs = await runQuery(
    `SELECT
       job_id AS jobId,
       source,
       title,
       company,
       location,
       is_remote AS isRemote,
       skills,
       salary_raw AS salaryRaw,
       salary_min_eur AS salaryMinEur,
       salary_max_eur AS salaryMaxEur,
       url,
       CAST(published_at AS VARCHAR) AS publishedAt
     FROM read_parquet('${silverGlob}', hive_partitioning = true)
     WHERE ${whereClause}
     ORDER BY salary_max_eur DESC NULLS LAST, published_at DESC NULLS LAST
     LIMIT ${safeLimit} OFFSET ${safeOffset}`,
    params
  );

  return { total, jobs };
}