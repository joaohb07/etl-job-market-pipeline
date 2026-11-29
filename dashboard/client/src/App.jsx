import { useEffect, useState, useCallback } from 'react';
import Header from './components/Header';
import KpiGrid from './components/KpiGrid';
import TopSkillsChart from './components/TopSkillsChart';
import PipelineScheduleCard from './components/PipelineScheduleCard';
import ObservabilityCard from './components/ObservabilityCard';
import JobsExplorerTable from './components/JobsExplorerTable';
import NotificationsFeed from './components/NotificationsFeed';

export default function App() {
  const [activeTab, setActiveTab] = useState('analytics');
  const [overview, setOverview] = useState(null);
  const [observability, setObservability] = useState(null);
  const [notificationsData, setNotificationsData] = useState({
    unreadCount: 0,
    notifications: [],
  });
  const [jobsData, setJobsData] = useState({ total: 0, jobs: [] });
  const [loading, setLoading] = useState(true);
  const [jobsLoading, setJobsLoading] = useState(false);

  const [scheduleMode, setScheduleMode] = useState('scheduled');
  const [scheduleInterval, setScheduleInterval] = useState(21600);
  const [scheduleSaving, setScheduleSaving] = useState(false);
  const [scheduleFeedback, setScheduleFeedback] = useState('');

  const [search, setSearch] = useState('');
  const [source, setSource] = useState('');
  const [selectedSkill, setSelectedSkill] = useState('');
  const [remoteOnly, setRemoteOnly] = useState(false);
  const [offset, setOffset] = useState(0);
  const limit = 12;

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

  const unreadCount = notificationsData.unreadCount || 0;

  return (
    <div className="min-h-screen bg-slate-950 text-slate-100">
      <Header
        activeTab={activeTab}
        onTabChange={setActiveTab}
        unreadCount={unreadCount}
        latestRunTimestamp={overview?.latestRunTimestamp}
        onRefresh={() => {
          fetchOverviewAndObs();
          if (activeTab === 'analytics') fetchJobs();
        }}
      />

      {activeTab === 'notifications' ? (
        <NotificationsFeed
          unreadCount={unreadCount}
          notifications={notificationsData.notifications}
          bus={observability?.eventBus}
          onMarkAllRead={handleMarkAllRead}
          onClearNotifications={handleClearNotifications}
        />
      ) : (
        <main className="max-w-7xl mx-auto px-4 sm:px-6 py-6 space-y-6">
          <KpiGrid loading={loading} kpis={overview?.kpis} />

          <section className="grid grid-cols-1 lg:grid-cols-3 gap-6">
            <TopSkillsChart
              loading={loading}
              topSkills={overview?.topSkills}
              selectedSkill={selectedSkill}
              onSkillToggle={handleSkillToggle}
              onClearSkill={() => setSelectedSkill('')}
            />

            <div className="space-y-6">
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
                        <div className="text-sm font-medium capitalize text-white">
                          {src.source}
                        </div>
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

              <PipelineScheduleCard
                mode={scheduleMode}
                intervalSeconds={scheduleInterval}
                saving={scheduleSaving}
                feedback={scheduleFeedback}
                onIntervalChange={(nextVal) => {
                  setScheduleInterval(nextVal);
                  handleSaveSchedule(scheduleMode, nextVal);
                }}
                onToggleMode={() => {
                  const toggled = scheduleMode === 'scheduled' ? 'paused' : 'scheduled';
                  handleSaveSchedule(toggled, scheduleInterval);
                }}
              />

              <ObservabilityCard
                etl={observability?.etl}
                bus={observability?.eventBus}
                onViewFeed={() => setActiveTab('notifications')}
              />
            </div>
          </section>

          <JobsExplorerTable
            jobsData={jobsData}
            jobsLoading={jobsLoading}
            search={search}
            onSearchChange={(val) => {
              setOffset(0);
              setSearch(val);
            }}
            source={source}
            onSourceChange={(val) => {
              setOffset(0);
              setSource(val);
            }}
            remoteOnly={remoteOnly}
            onRemoteOnlyChange={(val) => {
              setOffset(0);
              setRemoteOnly(val);
            }}
            onSkillToggle={handleSkillToggle}
            offset={offset}
            limit={limit}
            onPrevPage={() => setOffset((o) => Math.max(0, o - limit))}
            onNextPage={() => setOffset((o) => o + limit)}
          />
        </main>
      )}
    </div>
  );
}