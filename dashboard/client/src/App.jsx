/**
 * @fileoverview Main Job Market Data Lake & Analytics UI.
 * Displays Gold-layer KPIs, top skill demand bars, ingestion source breakdowns,
 * ETL/RabbitMQ observability health, and an interactive Silver-layer job explorer.
 */

import { useEffect, useState, useCallback } from 'react';
import {
  Activity,
  Briefcase,
  CheckCircle2,
  Database,
  ExternalLink,
  Filter,
  Globe,
  RefreshCw,
  Search,
  Server,
  Sparkles,
  XCircle,
} from 'lucide-react';

/**
 * Formats a numeric EUR compensation figure using Eurozone locale conventions without decimals.
 *
 * @param {number | null | undefined} val - Numeric EUR salary amount.
 * @returns {string} Formatted currency string (e.g., ``€85,000``) or ``N/A`` when nullish.
 */
function formatEur(val) {
  if (val === null || val === undefined) return 'N/A';
  return new Intl.NumberFormat('en-IE', {
    style: 'currency',
    currency: 'EUR',
    maximumFractionDigits: 0,
  }).format(val);
}

/**
 * Root dashboard view coordinating telemetry polling, Gold aggregate visualization,
 * and paginated DuckDB queries against the Silver job table.
 */
export default function App() {
  const [overview, setOverview] = useState(null);
  const [observability, setObservability] = useState(null);
  const [jobsData, setJobsData] = useState({ total: 0, jobs: [] });
  const [loading, setLoading] = useState(true);
  const [jobsLoading, setJobsLoading] = useState(false);

  // Silver job explorer filter and pagination state
  const [search, setSearch] = useState('');
  const [source, setSource] = useState('');
  const [selectedSkill, setSelectedSkill] = useState('');
  const [remoteOnly, setRemoteOnly] = useState(false);
  const [offset, setOffset] = useState(0);
  const limit = 12;

  /**
   * Fetches Gold-layer KPI aggregations and unified ETL + RabbitMQ telemetry in parallel.
   * Wrapped in ``useCallback`` with an empty dependency array to keep a stable function reference
   * across re-renders and avoid re-triggering the mount ``useEffect``.
   */
  const fetchOverviewAndObs = useCallback(async () => {
    try {
      // Relative paths (`api/...` without leading slash) ensure compatibility behind reverse-proxy subpaths
      const [ovRes, obsRes] = await Promise.all([
        fetch('api/analytics/overview'),
        fetch('api/observability'),
      ]);
      if (ovRes.ok) setOverview(await ovRes.json());
      if (obsRes.ok) setObservability(await obsRes.json());
    } catch (err) {
      console.error('Failed to load overview/observability:', err);
    } finally {
      setLoading(false);
    }
  }, []);

  /**
   * Queries paginated Silver-layer jobs whenever search text, source, skill tag,
   * remote toggle, or pagination offset changes.
   * Memoized via ``useCallback`` so ``useEffect`` executes only when query dependencies mutate.
   */
  const fetchJobs = useCallback(async () => {
    setJobsLoading(true);
    try {
      const params = new URLSearchParams({
        limit: String(limit),
        offset: String(offset),
      });
      if (search.trim()) params.set('search', search.trim());
      if (source) params.set('source', source);
      if (selectedSkill) params.set('skill', selectedSkill);
      if (remoteOnly) params.set('remote', 'true');

      const res = await fetch(`api/jobs?${params.toString()}`);
      if (res.ok) {
        setJobsData(await res.json());
      }
    } catch (err) {
      console.error('Failed to load jobs:', err);
    } finally {
      setJobsLoading(false);
    }
  }, [search, source, selectedSkill, remoteOnly, offset]);

  // Initial load of Gold KPIs and system observability on component mount
  useEffect(() => {
    fetchOverviewAndObs();
  }, [fetchOverviewAndObs]);

  // Re-query Silver Parquet partitions whenever any explorer filter or page offset updates
  useEffect(() => {
    fetchJobs();
  }, [fetchJobs]);

  /**
   * Toggles an active skill filter pill and resets pagination back to the first page.
   *
   * @param {string} skill - Lowercase normalized skill identifier.
   */
  const handleSkillToggle = (skill) => {
    setOffset(0);
    setSelectedSkill((prev) => (prev === skill ? '' : skill));
  };

  // Gold topSkills are sorted descending by jobCount, so index 0 establishes the 100% bar baseline
  const maxSkillCount = overview?.topSkills?.[0]?.jobCount || 1;
  const etl = observability?.etl;
  const bus = observability?.eventBus;

  return (
    <div className="min-h-screen bg-slate-950 text-slate-100">
      {/* Sticky Top Navigation & Snapshot Metadata */}
      <header className="border-b border-slate-800 bg-slate-900/80 backdrop-blur sticky top-0 z-20">
        <div className="max-w-7xl mx-auto px-4 sm:px-6 py-4 flex flex-wrap items-center justify-between gap-4">
          <div className="flex items-center gap-3">
            <div className="p-2 rounded-lg bg-indigo-500/15 border border-indigo-500/30 text-indigo-400">
              <Database className="w-5 h-5" />
            </div>
            <div>
              <h1 className="text-lg font-semibold tracking-tight text-white">
                Job Market Data Lake & Analytics
              </h1>
              <p className="text-xs text-slate-400">
                Medallion Architecture (PySpark + Parquet + DuckDB) • Snapshot Timestamp:{' '}
                <span className="text-slate-200 font-mono">
                  {overview?.latestRunTimestamp || 'No partition'}
                </span>
              </p>
            </div>
          </div>

          <button
            onClick={() => {
              fetchOverviewAndObs();
              fetchJobs();
            }}
            className="inline-flex items-center gap-2 px-3 py-1.5 rounded-lg text-xs font-medium bg-slate-800 hover:bg-slate-700 border border-slate-700 text-slate-200 transition cursor-pointer"
          >
            <RefreshCw className="w-3.5 h-3.5" />
            Refresh Telemetry
          </button>
        </div>
      </header>

      <main className="max-w-7xl mx-auto px-4 sm:px-6 py-6 space-y-6">
        {/* Headline KPI Summary Cards */}
        <section className="grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-4 gap-4">
          <div className="bg-slate-900 border border-slate-800 rounded-xl p-5">
            <div className="flex items-center justify-between text-slate-400 text-xs uppercase tracking-wider">
              <span>Valid Silver Jobs</span>
              <Briefcase className="w-4 h-4 text-indigo-400" />
            </div>
            <div className="mt-2 text-3xl font-bold text-white">
              {loading ? '—' : (overview?.kpis?.totalJobs ?? 0).toLocaleString()}
            </div>
            <p className="mt-1 text-xs text-slate-500">Deduplicated & schema-validated</p>
          </div>

          <div className="bg-slate-900 border border-slate-800 rounded-xl p-5">
            <div className="flex items-center justify-between text-slate-400 text-xs uppercase tracking-wider">
              <span>Remote Opportunities</span>
              <Globe className="w-4 h-4 text-emerald-400" />
            </div>
            <div className="mt-2 text-3xl font-bold text-emerald-400">
              {loading ? '—' : `${overview?.kpis?.remoteSharePct ?? 0}%`}
            </div>
            <p className="mt-1 text-xs text-slate-500">
              {(overview?.kpis?.remoteJobs ?? 0).toLocaleString()} remote positions
            </p>
          </div>

          <div className="bg-slate-900 border border-slate-800 rounded-xl p-5">
            <div className="flex items-center justify-between text-slate-400 text-xs uppercase tracking-wider">
              <span>Avg Min Salary (EUR)</span>
              <Sparkles className="w-4 h-4 text-amber-400" />
            </div>
            <div className="mt-2 text-3xl font-bold text-white">
              {loading ? '—' : formatEur(overview?.kpis?.avgSalaryMinEur)}
            </div>
            <p className="mt-1 text-xs text-slate-500">Normalized via Frankfurter FX</p>
          </div>

          <div className="bg-slate-900 border border-slate-800 rounded-xl p-5">
            <div className="flex items-center justify-between text-slate-400 text-xs uppercase tracking-wider">
              <span>Avg Max Salary (EUR)</span>
              <Activity className="w-4 h-4 text-sky-400" />
            </div>
            <div className="mt-2 text-3xl font-bold text-white">
              {loading ? '—' : formatEur(overview?.kpis?.avgSalaryMaxEur)}
            </div>
            <p className="mt-1 text-xs text-slate-500">Across disclosed salary bands</p>
          </div>
        </section>

        {/* Gold Skills Chart + Observability & Source Breakdown */}
        <section className="grid grid-cols-1 lg:grid-cols-3 gap-6">
          {/* Interactive Top 15 Skills Bar Chart (Gold Layer) */}
          <div className="lg:col-span-2 bg-slate-900 border border-slate-800 rounded-xl p-5">
            <div className="flex items-center justify-between mb-4">
              <div>
                <h2 className="text-base font-semibold text-white">
                  Top In-Demand Tech Skills (Gold Layer)
                </h2>
                <p className="text-xs text-slate-400">
                  Click any skill bar to filter the Silver jobs table below
                </p>
              </div>
              {selectedSkill && (
                <button
                  onClick={() => setSelectedSkill('')}
                  className="text-xs px-2.5 py-1 rounded-full bg-indigo-500/20 text-indigo-300 border border-indigo-500/40 hover:bg-indigo-500/30 cursor-pointer"
                >
                  Filter: {selectedSkill} ✕
                </button>
              )}
            </div>

            <div className="space-y-2.5">
              {(overview?.topSkills || []).map((item) => {
                const pct = Math.max(4, Math.round((item.jobCount / maxSkillCount) * 100));
                const isSelected = selectedSkill === item.skill;
                return (
                  <button
                    key={item.skill}
                    onClick={() => handleSkillToggle(item.skill)}
                    className={`w-full text-left group rounded-lg p-1.5 transition cursor-pointer ${
                      isSelected ? 'bg-indigo-500/15 ring-1 ring-indigo-500/50' : 'hover:bg-slate-800/60'
                    }`}
                  >
                    <div className="flex justify-between text-xs mb-1">
                      <span className="font-mono font-medium text-slate-200 group-hover:text-white">
                        {item.skill}
                      </span>
                      <span className="text-slate-400">{item.jobCount} jobs</span>
                    </div>
                    <div className="w-full h-2 bg-slate-800 rounded-full overflow-hidden">
                      <div
                        className={`h-full rounded-full transition-all duration-500 ${
                          isSelected ? 'bg-indigo-400' : 'bg-indigo-500/80 group-hover:bg-indigo-400'
                        }`}
                        style={{ width: `${pct}%` }}
                      />
                    </div>
                  </button>
                );
              })}
              {!loading && (!overview?.topSkills || overview.topSkills.length === 0) && (
                <p className="text-sm text-slate-500 py-8 text-center">
                  No Gold skill aggregations found yet. Run the ETL container first.
                </p>
              )}
            </div>
          </div>

          {/* Right Column: Source Distribution + Pipeline & Broker Telemetry */}
          <div className="space-y-6">
            {/* Gold Ingestion Source Summary */}
            <div className="bg-slate-900 border border-slate-800 rounded-xl p-5">
              <h2 className="text-base font-semibold text-white mb-3">
                Ingestion Sources (Gold)
              </h2>
              <div className="space-y-3">
                {(overview?.sources || []).map((src) => (
                  <div
                    key={src.source}
                    className="p-3 rounded-lg bg-slate-950/70 border border-slate-800 flex items-center justify-between"
                  >
                    <div>
                      <div className="text-sm font-medium capitalize text-white">{src.source}</div>
                      <div className="text-xs text-slate-400">
                        Remote: {src.remoteJobs} ({src.remoteSharePct}%)
                      </div>
                    </div>
                    <div className="text-right">
                      <div className="text-lg font-bold text-indigo-400">{src.totalJobs}</div>
                      <div className="text-[11px] text-slate-500">jobs</div>
                    </div>
                  </div>
                ))}
              </div>
            </div>

            {/* Pipeline & RabbitMQ Event Bus Observability */}
            <div className="bg-slate-900 border border-slate-800 rounded-xl p-5 space-y-4">
              <div className="flex items-center gap-2">
                <Server className="w-4 h-4 text-indigo-400" />
                <h2 className="text-base font-semibold text-white">Pipeline & Event Bus</h2>
              </div>

              {/* Latest PySpark ETL Run Telemetry */}
              <div className="p-3 rounded-lg bg-slate-950/70 border border-slate-800 space-y-1.5 text-xs">
                <div className="flex items-center justify-between">
                  <span className="text-slate-400">PySpark ETL Status</span>
                  {etl?.status === 'SUCCESS' ? (
                    <span className="inline-flex items-center gap-1 text-emerald-400 font-medium">
                      <CheckCircle2 className="w-3.5 h-3.5" /> SUCCESS
                    </span>
                  ) : (
                    <span className="inline-flex items-center gap-1 text-rose-400 font-medium">
                      <XCircle className="w-3.5 h-3.5" /> {etl?.status || 'UNKNOWN'}
                    </span>
                  )}
                </div>
                <div className="flex justify-between text-slate-400">
                  <span>Execution Duration</span>
                  <span className="text-slate-200 font-mono">
                    {etl?.total_pipeline_duration_ms
                      ? `${(etl.total_pipeline_duration_ms / 1000).toFixed(1)}s`
                      : '—'}
                  </span>
                </div>
                <div className="flex justify-between text-slate-400">
                  <span>Duplicates / Dropped</span>
                  <span className="text-slate-200 font-mono">
                    {etl?.silver ? `${etl.silver.duplicates_removed} / ${etl.silver.rows_dropped}` : '—'}
                  </span>
                </div>
              </div>

              {/* RabbitMQ Notification Worker Status */}
              <div className="p-3 rounded-lg bg-slate-950/70 border border-slate-800 space-y-1.5 text-xs">
                <div className="flex items-center justify-between">
                  <span className="text-slate-400">RabbitMQ Event Worker</span>
                  <span
                    className={`font-medium ${
                      bus?.brokerConnected ? 'text-emerald-400' : 'text-amber-400'
                    }`}
                  >
                    {bus?.brokerConnected ? 'CONNECTED' : 'OFFLINE'}
                  </span>
                </div>
                <div className="flex justify-between text-slate-400">
                  <span>Delivered / Retried / DLQ</span>
                  <span className="text-slate-200 font-mono">
                    {bus?.stats
                      ? `${bus.stats.processed} / ${bus.stats.retried} / ${bus.stats.deadLettered}`
                      : '0 / 0 / 0'}
                  </span>
                </div>
              </div>
            </div>
          </div>
        </section>

        {/* Silver Layer Job Explorer Table */}
        <section className="bg-slate-900 border border-slate-800 rounded-xl overflow-hidden">
          <div className="p-5 border-b border-slate-800 flex flex-col md:flex-row md:items-center justify-between gap-4">
            <div>
              <h2 className="text-base font-semibold text-white">
                Silver Layer Job Explorer ({jobsData.total.toLocaleString()} matches)
              </h2>
              <p className="text-xs text-slate-400">
                Queried directly from partitioned Parquet via DuckDB
              </p>
            </div>

            {/* Search, Source, and Remote Filter Controls */}
            <div className="flex flex-wrap items-center gap-2.5">
              <div className="relative">
                <Search className="w-4 h-4 text-slate-500 absolute left-3 top-1/2 -translate-y-1/2" />
                <input
                  type="text"
                  value={search}
                  onChange={(e) => {
                    setOffset(0);
                    setSearch(e.target.value);
                  }}
                  placeholder="Search title, company, location..."
                  className="pl-9 pr-3 py-1.5 text-xs bg-slate-950 border border-slate-700 rounded-lg text-slate-100 placeholder-slate-500 focus:outline-none focus:border-indigo-500 w-60"
                />
              </div>

              <div className="inline-flex items-center gap-1.5 bg-slate-950 border border-slate-700 rounded-lg px-2.5 py-1.5">
                <Filter className="w-3.5 h-3.5 text-slate-400" />
                <select
                  value={source}
                  onChange={(e) => {
                    setOffset(0);
                    setSource(e.target.value);
                  }}
                  className="bg-transparent text-xs text-slate-200 focus:outline-none"
                >
                  <option value="">All Sources</option>
                  <option value="remotive">Remotive</option>
                  <option value="arbeitnow">Arbeitnow</option>
                </select>
              </div>

              <label className="inline-flex items-center gap-2 text-xs text-slate-300 bg-slate-950 border border-slate-700 rounded-lg px-3 py-1.5 cursor-pointer select-none">
                <input
                  type="checkbox"
                  checked={remoteOnly}
                  onChange={(e) => {
                    setOffset(0);
                    setRemoteOnly(e.target.checked);
                  }}
                  className="rounded border-slate-600 text-indigo-500 focus:ring-0"
                />
                Remote only
              </label>
            </div>
          </div>

          <div className="overflow-x-auto">
            <table className="w-full text-left border-collapse">
              <thead>
                <tr className="bg-slate-950/60 border-b border-slate-800 text-[11px] uppercase tracking-wider text-slate-400">
                  <th className="py-3 px-4">Role & Company</th>
                  <th className="py-3 px-4">Source</th>
                  <th className="py-3 px-4">Location</th>
                  <th className="py-3 px-4">Salary (EUR)</th>
                  <th className="py-3 px-4">Normalized Skills</th>
                  <th className="py-3 px-4 text-right">Link</th>
                </tr>
              </thead>
              <tbody className="divide-y divide-slate-800/80 text-xs">
                {jobsLoading ? (
                  <tr>
                    <td colSpan={6} className="py-10 text-center text-slate-500">
                      Querying Parquet partitions...
                    </td>
                  </tr>
                ) : jobsData.jobs.length === 0 ? (
                  <tr>
                    <td colSpan={6} className="py-10 text-center text-slate-500">
                      No jobs match the current filters.
                    </td>
                  </tr>
                ) : (
                  jobsData.jobs.map((job) => (
                    <tr key={job.jobId} className="hover:bg-slate-800/40 transition">
                      <td className="py-3 px-4">
                        <div className="font-medium text-slate-100">{job.title}</div>
                        <div className="text-slate-400">{job.company}</div>
                      </td>
                      <td className="py-3 px-4">
                        <span className="px-2 py-0.5 rounded-full text-[11px] font-medium capitalize bg-slate-800 text-slate-300 border border-slate-700">
                          {job.source}
                        </span>
                      </td>
                      <td className="py-3 px-4 text-slate-300">
                        <div>{job.location || 'Unspecified'}</div>
                        {job.isRemote && (
                          <span className="inline-block mt-0.5 text-[10px] font-semibold px-1.5 py-0.2 rounded bg-emerald-500/15 text-emerald-400 border border-emerald-500/30">
                            REMOTE
                          </span>
                        )}
                      </td>
                      <td className="py-3 px-4 font-mono text-slate-200">
                        {job.salaryMinEur || job.salaryMaxEur ? (
                          <span>
                            {formatEur(job.salaryMinEur)} – {formatEur(job.salaryMaxEur)}
                          </span>
                        ) : (
                          <span className="text-slate-500">{job.salaryRaw || 'Not disclosed'}</span>
                        )}
                      </td>
                      <td className="py-3 px-4">
                        <div className="flex flex-wrap gap-1 max-w-xs">
                          {(job.skills || []).slice(0, 5).map((sk) => (
                            <button
                              key={sk}
                              onClick={() => handleSkillToggle(sk)}
                              className="px-1.5 py-0.5 rounded bg-indigo-500/10 text-indigo-300 border border-indigo-500/20 hover:bg-indigo-500/25 font-mono text-[10px] cursor-pointer"
                            >
                              {sk}
                            </button>
                          ))}
                        </div>
                      </td>
                      <td className="py-3 px-4 text-right">
                        {job.url ? (
                          <a
                            href={job.url}
                            target="_blank"
                            rel="noreferrer"
                            className="inline-flex items-center gap-1 text-indigo-400 hover:text-indigo-300 font-medium"
                          >
                            Apply <ExternalLink className="w-3 h-3" />
                          </a>
                        ) : (
                          '—'
                        )}
                      </td>
                    </tr>
                  ))
                )}
              </tbody>
            </table>
          </div>

          {/* Pagination Footer */}
          <div className="px-5 py-3 bg-slate-950/50 border-t border-slate-800 flex items-center justify-between text-xs text-slate-400">
            <span>
              Showing {jobsData.total === 0 ? 0 : offset + 1}–
              {Math.min(offset + limit, jobsData.total)} of {jobsData.total}
            </span>
            <div className="flex gap-2">
              <button
                disabled={offset === 0}
                onClick={() => setOffset((o) => Math.max(0, o - limit))}
                className="px-3 py-1 rounded bg-slate-800 hover:bg-slate-700 disabled:opacity-40 text-slate-200 cursor-pointer disabled:cursor-not-allowed"
              >
                Previous
              </button>
              <button
                disabled={offset + limit >= jobsData.total}
                onClick={() => setOffset((o) => o + limit)}
                className="px-3 py-1 rounded bg-slate-800 hover:bg-slate-700 disabled:opacity-40 text-slate-200 cursor-pointer disabled:cursor-not-allowed"
              >
                Next
              </button>
            </div>
          </div>
        </section>
      </main>
    </div>
  );
}