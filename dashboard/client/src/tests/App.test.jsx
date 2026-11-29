import { render, screen, waitFor } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { describe, it, expect, vi, beforeEach } from 'vitest';
import App from '../App';

const mockOverview = {
  latestRunTimestamp: '2026-11-29T11-33-27Z',
  kpis: {
    totalJobs: 916,
    remoteJobs: 87,
    remoteSharePct: 9.5,
    avgSalaryMinEur: 49911,
    avgSalaryMaxEur: 100963,
  },
  sources: [
    { source: 'arbeitnow', totalJobs: 900, remoteJobs: 71, remoteSharePct: 7.9 },
    { source: 'remotive', totalJobs: 16, remoteJobs: 16, remoteSharePct: 100 },
  ],
  topSkills: [
    { skill: 'python', jobCount: 74 },
    { skill: 'typescript', jobCount: 52 },
  ],
};

const mockObservability = {
  etl: {
    status: 'SUCCESS',
    total_pipeline_duration_ms: 18900,
    silver: { duplicates_removed: 0, rows_dropped: 0 },
  },
  eventBus: {
    brokerConnected: true,
    stats: { processed: 3, retried: 0, deadLettered: 0 },
  },
  schedule: {
    mode: 'scheduled',
    intervalSeconds: 21600,
  },
};

const mockNotifications = {
  unreadCount: 1,
  notifications: [
    {
      id: 'notif-1',
      severity: 'success',
      title: 'ETL Pipeline Completed',
      summary: 'Processed 916 valid Silver jobs.',
      type: 'etl.pipeline.completed',
      read: false,
      attempts: 1,
      createdAt: '2026-11-29T11:33:46Z',
      metrics: { sources: ['remotive', 'arbeitnow'] },
    },
  ],
};

const mockJobs = {
  total: 1,
  jobs: [
    {
      jobId: 'job-1',
      title: 'Senior Data Engineer',
      company: 'Acme Data',
      source: 'remotive',
      location: 'Europe',
      isRemote: true,
      salaryMinEur: 80000,
      salaryMaxEur: 110000,
      skills: ['python', 'spark'],
      url: 'https://example.com/jobs/1',
    },
  ],
};

describe('Job Market Analytics Dashboard (App)', () => {
  beforeEach(() => {
    vi.restoreAllMocks();
    global.fetch = vi.fn((url, options) => {
      if (url === 'api/analytics/overview') {
        return Promise.resolve({ ok: true, json: () => Promise.resolve(mockOverview) });
      }
      if (url === 'api/observability') {
        return Promise.resolve({ ok: true, json: () => Promise.resolve(mockObservability) });
      }
      if (url === 'api/notifications' && (!options || !options.method)) {
        return Promise.resolve({ ok: true, json: () => Promise.resolve(mockNotifications) });
      }
      if (url === 'api/notifications/read-all' && options?.method === 'PATCH') {
        return Promise.resolve({ ok: true, json: () => Promise.resolve({ unreadCount: 0 }) });
      }
      if (url.startsWith('api/jobs')) {
        return Promise.resolve({ ok: true, json: () => Promise.resolve(mockJobs) });
      }
      if (url === 'api/schedule' && options?.method === 'PUT') {
        const body = JSON.parse(options.body);
        return Promise.resolve({ ok: true, json: () => Promise.resolve(body) });
      }
      return Promise.resolve({ ok: false, json: () => Promise.resolve({}) });
    });
  });

  it('renders Gold KPIs, top skills, and Silver job rows after initial fetch', async () => {
    render(<App />);

    expect(await screen.findByText('916')).toBeInTheDocument();
    expect(screen.getByText('9.5%')).toBeInTheDocument();
    expect(screen.getByText('€49,911')).toBeInTheDocument();
    expect(screen.getByText('Senior Data Engineer')).toBeInTheDocument();
    expect(screen.getByText('Acme Data')).toBeInTheDocument();
  });

  it('updates pipeline schedule interval via PUT api/schedule and shows confirmation', async () => {
    const user = userEvent.setup();
    render(<App />);

    const select = await screen.findByLabelText(/execution frequency/i);
    await user.selectOptions(select, '3600');

    await waitFor(() => {
      expect(global.fetch).toHaveBeenCalledWith(
        'api/schedule',
        expect.objectContaining({
          method: 'PUT',
          body: JSON.stringify({ mode: 'scheduled', intervalSeconds: 3600 }),
        })
      );
    });

    expect(await screen.findByText('Schedule saved')).toBeInTheDocument();
  });

  it('displays error feedback when PUT api/schedule fails (e.g. EACCES)', async () => {
    const user = userEvent.setup();
    render(<App />);

    const pauseBtn = await screen.findByRole('button', { name: /pause/i });

    global.fetch.mockImplementationOnce(() =>
      Promise.resolve({ ok: false, status: 500, json: () => Promise.resolve({}) })
    );

    await user.click(pauseBtn);
    expect(await screen.findByText('Failed to save')).toBeInTheDocument();
  });

  it('filters Silver jobs when clicking a skill bar in TopSkillsChart', async () => {
    const user = userEvent.setup();
    render(<App />);

    const pythonBar = await screen.findByRole('button', { name: /python\s*74 jobs/i });
    await user.click(pythonBar);

    await waitFor(() => {
      expect(global.fetch).toHaveBeenCalledWith(expect.stringContaining('skill=python'));
    });
    expect(screen.getByText(/Filter: python/i)).toBeInTheDocument();
  });

  it('switches to Notifications tab and marks all notifications as read', async () => {
    const user = userEvent.setup();
    render(<App />);

    const notifTab = await screen.findByRole('button', { name: /notifications/i });
    await user.click(notifTab);

    expect(await screen.findByText('ETL Pipeline Completed')).toBeInTheDocument();

    const markReadBtn = screen.getByRole('button', { name: /mark all read/i });
    await user.click(markReadBtn);

    await waitFor(() => {
      expect(global.fetch).toHaveBeenCalledWith('api/notifications/read-all', { method: 'PATCH' });
    });
  });
});