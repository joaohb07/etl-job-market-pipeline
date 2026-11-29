/**
 * @fileoverview Main Job Market Data Lake & Analytics UI.
 * Coordinates Gold-layer KPIs, Silver-layer DuckDB explorer, an in-app RabbitMQ
 * pipeline notification center, and dynamic ETL schedule configuration.
 */

import { useEffect, useState, useCallback } from 'react';
import {
  Activity,
  AlertTriangle,
  Bell,
  Briefcase,
  CheckCheck,
  CheckCircle2,
  Clock,
  Database,
  ExternalLink,
  Filter,
  Globe,
  LayoutDashboard,
  PauseCircle,
  PlayCircle,
  RefreshCw,
  Search,
  Server,
  Sparkles,
  Trash2,
  XCircle,
} from 'lucide-react';

const SCHEDULE_OPTIONS = [
  { value: 3600, label: 'Every 1 hour' },
  { value: 10800, label: 'Every 3 hours' },
  { value: 21600, label: 'Every 6 hours (Default)' },
  { value: 43200, label: 'Every 12 hours' },
  { value: 86400, label: 'Every 24 hours' },
];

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
 * Formats an ISO timestamp into a readable local date & time string.
 *
 * @param {string | null | undefined} iso
 * @returns {string}
 */
function formatDateTime(iso) {
  if (!iso) return '—';
  const date = new Date(iso);
  if (Number.isNaN(date.getTime())) return iso;
  return date.toLocaleString(undefined, {
    month: 'short',
    day: 'numeric',
    hour: '2-digit',
    minute: '2-digit',
    second: '2-digit',
  });
}

/**
 * Root dashboard view coordinating telemetry polling, Gold aggregate visualization,
 * paginated Silver job queries, in-app pipeline notifications, and schedule settings.
 */
export default function App() {
  const [activeTab, setActiveTab] = useState('analytics'); // 'analytics' | 'notifications'
  const [overview, setOverview] = useState(null);
  const [observability, setObservability] = useState(null);
  const [notificationsData, setNotificationsData] = useState({
    unreadCount: 0,
    notifications: [],
  });
  const [jobsData, setJobsData] = useState({ total: 0, jobs: [] });
  const [loading, setLoading] = useState(true);
  const [jobsLoading, setJobsLoading] = useState(false);

  // Pipeline schedule configuration state
  const [scheduleMode, setScheduleMode] = useState('scheduled');
  const [scheduleInterval, setScheduleInterval] = useState(21600);
  const [scheduleSaving, setScheduleSaving] = useState(false);
  const [scheduleFeedback, setScheduleFeedback] = useState('');

  // Silver job explorer filter and pagination state
  const [search, setSearch] = useState('');
  const [source, setSource] = useState('');
  const [selectedSkill, setSelectedSkill] = useState('');
  const [remoteOnly, setRemoteOnly] = useState(false);
  const [offset, setOffset] = useState(0);
  const limit = 12;

  /**
   * Fetches Gold-layer KPIs, unified ETL/RabbitMQ observability, and in-app notifications.
   */
  const fetchOverviewAndObs = useCallback(async () => {
    try {
      const [ovRes, obsRes, notifRes] = await Promise.all([
        fetch('api/analytics/overview'),
        fetch('api/observability'),
        fetch('api/notifications'),
      ]);

      if (ovRes.ok) setOverview(await ovRes.json());
      if (obsRes.ok) {
        const obsJson = await obsRes.json();
        setObservability(obsJson);
        if (obsJson.schedule) {
          setScheduleMode(obsJson.schedule.mode || 'scheduled');
          setScheduleInterval(Number(obsJson.schedule.intervalSeconds || 21600));
        }
      }
      if (notifRes.ok) {
        setNotificationsData(await notifRes.json());
      }
    } catch (err) {
      console.error('Failed to load overview/observability:', err);
    } finally {
      setLoading(false);
    }
  }, []);

  /**
   * Queries paginated Silver-layer jobs whenever explorer filters or offset change.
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

  useEffect(() => {
    fetchOverviewAndObs();
  }, [fetchOverviewAndObs]);

  useEffect(() => {
    fetchJobs();
  }, [fetchJobs]);

  const handleSkillToggle = (skill) => {
    setOffset(0);
    setSelectedSkill((prev) => (prev === skill ? '' : skill));
  };

  /**
   * Persists the updated ETL schedule interval or pause state via the BFF API.
   */
  const handleSaveSchedule = async (nextMode = scheduleMode, nextInterval = scheduleInterval) => {
    setScheduleSaving(true);
    setScheduleFeedback('');
    try {
      const res = await fetch('api/schedule', {
        method: 'PUT',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({
          mode: nextMode,
          intervalSeconds: Number(nextInterval),
        }),
      });
      if (res.ok) {
        const saved = await res.json();
        setScheduleMode(saved.mode);
        setScheduleInterval(saved.intervalSeconds);
        setScheduleFeedback('Schedule saved');
        setTimeout(() => setScheduleFeedback(''), 3000);
      } else {
        setScheduleFeedback('Failed to save');
        await fetchOverviewAndObs();
      }
    } catch (err) {
      console.error('Failed to save schedule:', err);
      setScheduleFeedback('Network error');
      await fetchOverviewAndObs();
    } finally {
      setScheduleSaving(false);
    }
  };

  const handleMarkAllRead = async () => {
    try {
      const res = await fetch('api/notifications/read-all', { method: 'PATCH' });
      if (res.ok) {
        setNotificationsData((prev) => ({
          unreadCount: 0,
          notifications: prev.notifications.map((n) => ({ ...n, read: true })),
        }));
      }
    } catch (err) {
      console.error('Failed to mark notifications read:', err);
    }
  };

  const handleClearNotifications = async () => {
    try {
      const res = await fetch('api/notifications', { method: 'DELETE' });
      if (res.ok) {
        setNotificationsData({ unreadCount: 0, notifications: [] });
      }
    } catch (err) {
      console.error('Failed to clear notifications:', err);
    }
  };

  const maxSkillCount = overview?.topSkills?.[0]?.jobCount || 1;
  const etl = observability?.etl;
  const bus = observability?.eventBus;
  const unreadCount = notificationsData.unreadCount || 0;

  return (
    <div className="min-h-screen bg-slate-950 text-slate-100">
      {/* Sticky Top Navigation & View Switcher */}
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
                Medallion Architecture (PySpark + Parquet + DuckDB) • Snapshot:{' '}
                <span className="text-slate-200 font-mono">
                  {overview?.latestRunTimestamp || 'No partition'}
                </span>
              </p>
            </div>
          </div>

          <div className="flex flex-wrap items-center gap-2">
            {/* Primary Navigation Tabs */}
            <nav className="inline-flex rounded-lg bg-slate-950 p-1 border border-slate-800">
              <button
                onClick={() => setActiveTab('analytics')}
                className={`inline-flex items-center gap-1.5 px-3 py-1.5 rounded-md text-xs font-medium transition cursor-pointer ${
                  activeTab === 'analytics'
                    ? 'bg-indigo-600 text-white shadow-sm'
                    : 'text-slate-400 hover:text-slate-200'
                }`}
              >
                <LayoutDashboard className="w-3.5 h-3.5" />
                Analytics
              </button>

              <button
                onClick={() => setActiveTab('notifications')}
                className={`inline-flex items-center gap-1.5 px-3 py-1.5 rounded-md text-xs font-medium transition cursor-pointer ${
                  activeTab === 'notifications'
                    ? 'bg-indigo-600 text-white shadow-sm'
                    : 'text-slate-400 hover:text-slate-200'
                }`}
              >
                <Bell className="w-3.5 h-3.5" />
                Notifications
                {unreadCount > 0 && (
                  <span className="ml-1 px-1.5 py-0.2 rounded-full text-[10px] font-bold bg-rose-500 text-white">
                    {unreadCount}
                  </span>
                )}
              </button>
            </nav>

            <button
              onClick={() => {
                fetchOverviewAndObs();
                if (activeTab === 'analytics') fetchJobs();
              }}
              className="inline-flex items-center gap-2 px-3 py-2 rounded-lg text-xs font-medium bg-slate-800 hover:bg-slate-700 border border-slate-700 text-slate-200 transition cursor-pointer"
            >
              <RefreshCw className="w-3.5 h-3.5" />
              Refresh
            </button>
          </div>
        </div>
      </header>

      {activeTab === 'notifications' ? (
        /* IN-APP PIPELINE NOTIFICATION CENTER VIEW */
        <main className="max-w-5xl mx-auto px-4 sm:px-6 py-6 space-y-6">
          {/* Header & Broker Summary Strip */}
          <div className="bg-slate-900 border border-slate-800 rounded-xl p-5 flex flex-col sm:flex-row sm:items-center justify-between gap-4">
            <div>
              <div className="flex items-center gap-2">
                <Bell className="w-4 h-4 text-indigo-400" />
                <h2 className="text-base font-semibold text-white">
                  Pipeline Event & Notification Feed
                </h2>
              </div>
              <p className="text-xs text-slate-400 mt-1">
                Consumed asynchronously via RabbitMQ topic exchange (
                <span className="font-mono text-slate-300">job_market.events</span>) with exponential
                retry & DLQ protection.
              </p>
            </div>

            <div className="flex flex-wrap items-center gap-2">
              <button
                onClick={handleMarkAllRead}
                disabled={unreadCount === 0}
                className="inline-flex items-center gap-1.5 px-3 py-1.5 rounded-lg text-xs font-medium bg-slate-800 hover:bg-slate-700 disabled:opacity-40 border border-slate-700 text-slate-200 transition cursor-pointer disabled:cursor-not-allowed"
              >
                <CheckCheck className="w-3.5 h-3.5 text-emerald-400" />
                Mark all read
              </button>

              <button
                onClick={handleClearNotifications}
                disabled={notificationsData.notifications.length === 0}
                className="inline-flex items-center gap-1.5 px-3 py-1.5 rounded-lg text-xs font-medium bg-slate-800 hover:bg-rose-950/60 disabled:opacity-40 border border-slate-700 hover:border-rose-800 text-slate-300 hover:text-rose-300 transition cursor-pointer disabled:cursor-not-allowed"
              >
                <Trash2 className="w-3.5 h-3.5" />
                Clear feed
              </button>
            </div>
          </div>

          {/* Broker Delivery Counters */}
          <div className="grid grid-cols-2 sm:grid-cols-4 gap-4">
            <div className="bg-slate-900 border border-slate-800 rounded-xl p-4">
              <div className="text-[11px] uppercase tracking-wider text-slate-400">Broker Status</div>
              <div
                className={`mt-1 text-lg font-bold ${
                  bus?.brokerConnected ? 'text-emerald-400' : 'text-amber-400'
                }`}
              >
                {bus?.brokerConnected ? 'CONNECTED' : 'OFFLINE'}
              </div>
            </div>
            <div className="bg-slate-900 border border-slate-800 rounded-xl p-4">
              <div className="text-[11px] uppercase tracking-wider text-slate-400">Delivered</div>
              <div className="mt-1 text-lg font-bold text-white font-mono">
                {bus?.stats?.processed ?? 0}
              </div>
            </div>
            <div className="bg-slate-900 border border-slate-800 rounded-xl p-4">
              <div className="text-[11px] uppercase tracking-wider text-slate-400">Retried</div>
              <div className="mt-1 text-lg font-bold text-amber-300 font-mono">
                {bus?.stats?.retried ?? 0}
              </div>
            </div>
            <div className="bg-slate-900 border border-slate-800 rounded-xl p-4">
              <div className="text-[11px] uppercase tracking-wider text-slate-400">
                Dead-Lettered (DLQ)
              </div>
              <div className="mt-1 text-lg font-bold text-rose-400 font-mono">
                {bus?.stats?.deadLettered ?? 0}
              </div>
            </div>
          </div>

          {/* Notification Timeline List */}
          <div className="space-y-3">
            {notificationsData.notifications.length === 0 ? (
              <div className="bg-slate-900 border border-slate-800 rounded-xl py-14 px-6 text-center">
                <Bell className="w-8 h-8 text-slate-600 mx-auto mb-3" />
                <p className="text-sm font-medium text-slate-300">No pipeline notifications yet</p>
                <p className="text-xs text-slate-500 mt-1">
                  Notifications will appear here automatically each time the ETL container finishes or
                  reports an error.
                </p>
              </div>
            ) : (
              notificationsData.notifications.map((item) => {
                const isError = item.severity === 'error';
                const isWarning = item.severity === 'warning';

                return (
                  <div
                    key={item.id}
                    className={`rounded-xl border p-4 transition ${
                      !item.read
                        ? 'bg-slate-900 border-indigo-500/50 shadow-sm'
                        : 'bg-slate-900/70 border-slate-800'
                    }`}
                  >
                    <div className="flex items-start justify-between gap-4">
                      <div className="flex items-start gap-3">
                        <div className="mt-0.5">
                          {isError ? (
                            <XCircle className="w-5 h-5 text-rose-400" />
                          ) : isWarning ? (
                            <AlertTriangle className="w-5 h-5 text-amber-400" />
                          ) : (
                            <CheckCircle2 className="w-5 h-5 text-emerald-400" />
                          )}
                        </div>

                        <div className="space-y-1">
                          <div className="flex flex-wrap items-center gap-2">
                            <span className="text-sm font-semibold text-white">{item.title}</span>
                            {!item.read && (
                              <span className="px-2 py-0.5 rounded-full text-[10px] font-semibold bg-indigo-500/20 text-indigo-300 border border-indigo-500/40">
                                NEW
                              </span>
                            )}
                            <span className="px-2 py-0.5 rounded text-[11px] font-mono bg-slate-950 text-slate-400 border border-slate-800">
                              {item.type}
                            </span>
                          </div>

                          <p className="text-xs text-slate-300 leading-relaxed">{item.summary}</p>

                          {Array.isArray(item.metrics?.sources) &&
                            item.metrics.sources.length > 0 && (
                              <div className="flex flex-wrap gap-1.5 pt-1">
                                {item.metrics.sources.map((src) => (
                                  <span
                                    key={src}
                                    className="px-2 py-0.5 rounded bg-slate-950 border border-slate-800 text-[11px] font-mono text-slate-400"
                                  >
                                    {src}
                                  </span>
                                ))}
                              </div>
                            )}
                        </div>
                      </div>

                      <div className="text-right shrink-0">
                        <div className="text-xs text-slate-400 font-mono">
                          {formatDateTime(item.createdAt)}
                        </div>
                        <div className="text-[11px] text-slate-500 mt-0.5">
                          Attempt #{item.attempts || 1}
                        </div>
                      </div>
                    </div>
                  </div>
                );
              })
            )}
          </div>
        </main>
      ) : (
        /* MAIN ANALYTICS & EXPLORER VIEW */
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

          {/* Gold Skills Chart + Observability, Schedule Config & Source Breakdown */}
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
                        isSelected
                          ? 'bg-indigo-500/15 ring-1 ring-indigo-500/50'
                          : 'hover:bg-slate-800/60'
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
                            isSelected
                              ? 'bg-indigo-400'
                              : 'bg-indigo-500/80 group-hover:bg-indigo-400'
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

            {/* Right Column: Source Distribution + Pipeline Schedule + Telemetry */}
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

              {/* Pipeline Schedule Configuration Card */}
              <div className="bg-slate-900 border border-slate-800 rounded-xl p-5 space-y-3">
                <div className="flex items-center justify-between">
                  <div className="flex items-center gap-2">
                    <Clock className="w-4 h-4 text-indigo-400" />
                    <h2 className="text-base font-semibold text-white">Pipeline Schedule</h2>
                  </div>
                  {scheduleFeedback && (
                    <span className="text-[11px] font-medium text-emerald-400">
                      {scheduleFeedback}
                    </span>
                  )}
                </div>

                <p className="text-xs text-slate-400">
                  Configure how often the PySpark ETL container automatically ingests new jobs.
                </p>

                <div className="space-y-2.5 pt-1">
                  <div>
                    <label className="block text-[11px] uppercase tracking-wider text-slate-400 mb-1">
                      Execution Frequency
                    </label>
                    <select
                      value={scheduleInterval}
                      disabled={scheduleSaving}
                      onChange={(e) => {
                        const nextVal = Number(e.target.value);
                        setScheduleInterval(nextVal);
                        handleSaveSchedule(scheduleMode, nextVal);
                      }}
                      className="w-full px-3 py-2 text-xs bg-slate-950 border border-slate-700 rounded-lg text-slate-100 focus:outline-none focus:border-indigo-500"
                    >
                      {SCHEDULE_OPTIONS.map((opt) => (
                        <option key={opt.value} value={opt.value}>
                          {opt.label}
                        </option>
                      ))}
                    </select>
                  </div>

                  <div className="flex items-center justify-between pt-1">
                    <span className="text-xs text-slate-400">
                      Scheduler State:{' '}
                      <strong
                        className={
                          scheduleMode === 'scheduled' ? 'text-emerald-400' : 'text-amber-400'
                        }
                      >
                        {scheduleMode === 'scheduled' ? 'ACTIVE' : 'PAUSED'}
                      </strong>
                    </span>

                    <button
                      onClick={() => {
                        const toggled = scheduleMode === 'scheduled' ? 'paused' : 'scheduled';
                        handleSaveSchedule(toggled, scheduleInterval);
                      }}
                      disabled={scheduleSaving}
                      className="inline-flex items-center gap-1.5 px-2.5 py-1.5 rounded-lg text-xs font-medium bg-slate-800 hover:bg-slate-700 border border-slate-700 text-slate-200 transition cursor-pointer"
                    >
                      {scheduleMode === 'scheduled' ? (
                        <>
                          <PauseCircle className="w-3.5 h-3.5 text-amber-400" />
                          Pause
                        </>
                      ) : (
                        <>
                          <PlayCircle className="w-3.5 h-3.5 text-emerald-400" />
                          Resume
                        </>
                      )}
                    </button>
                  </div>
                </div>
              </div>

              {/* Pipeline & RabbitMQ Event Bus Observability */}
              <div className="bg-slate-900 border border-slate-800 rounded-xl p-5 space-y-4">
                <div className="flex items-center justify-between">
                  <div className="flex items-center gap-2">
                    <Server className="w-4 h-4 text-indigo-400" />
                    <h2 className="text-base font-semibold text-white">Pipeline & Event Bus</h2>
                  </div>
                  <button
                    onClick={() => setActiveTab('notifications')}
                    className="text-xs text-indigo-400 hover:text-indigo-300 cursor-pointer"
                  >
                    View feed →
                  </button>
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
                      {etl?.silver
                        ? `${etl.silver.duplicates_removed} / ${etl.silver.rows_dropped}`
                        : '—'}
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
      )}
    </div>
  );
}