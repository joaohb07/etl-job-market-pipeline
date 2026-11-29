import { render, screen } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { describe, it, expect, vi } from 'vitest';
import JobsExplorerTable from '../components/JobsExplorerTable';

describe('<JobsExplorerTable />', () => {
  const sampleJobs = {
    total: 25,
    jobs: [
      {
        jobId: 'j1',
        title: 'Backend Engineer',
        company: 'TechCorp',
        source: 'arbeitnow',
        location: 'Berlin',
        isRemote: true,
        salaryMinEur: 70000,
        salaryMaxEur: 90000,
        skills: ['node', 'postgres'],
        url: 'https://example.com/j1',
      },
    ],
  };

  it('renders job rows and triggers filter and pagination callbacks', async () => {
    const user = userEvent.setup();
    const onSearchChange = vi.fn();
    const onSourceChange = vi.fn();
    const onRemoteOnlyChange = vi.fn();
    const onSkillToggle = vi.fn();
    const onNextPage = vi.fn();

    render(
      <JobsExplorerTable
        jobsData={sampleJobs}
        jobsLoading={false}
        search=""
        onSearchChange={onSearchChange}
        source=""
        onSourceChange={onSourceChange}
        remoteOnly={false}
        onRemoteOnlyChange={onRemoteOnlyChange}
        onSkillToggle={onSkillToggle}
        offset={0}
        limit={12}
        onPrevPage={vi.fn()}
        onNextPage={onNextPage}
      />
    );

    expect(screen.getByText('Backend Engineer')).toBeInTheDocument();
    expect(screen.getByText('REMOTE')).toBeInTheDocument();
    expect(screen.getByText('€70,000 – €90,000')).toBeInTheDocument();
    expect(screen.getByRole('link', { name: /apply/i })).toHaveAttribute(
      'href',
      'https://example.com/j1'
    );

    await user.type(screen.getByPlaceholderText(/search title/i), 'Go');
    expect(onSearchChange).toHaveBeenCalled();

    await user.selectOptions(screen.getByLabelText(/filter by source/i), 'remotive');
    expect(onSourceChange).toHaveBeenCalledWith('remotive');

    await user.click(screen.getByLabelText(/remote only/i));
    expect(onRemoteOnlyChange).toHaveBeenCalledWith(true);

    await user.click(screen.getByRole('button', { name: 'postgres' }));
    expect(onSkillToggle).toHaveBeenCalledWith('postgres');

    expect(screen.getByRole('button', { name: /previous/i })).toBeDisabled();
    await user.click(screen.getByRole('button', { name: /next/i }));
    expect(onNextPage).toHaveBeenCalledTimes(1);
  });

  it('renders empty message when no jobs match filters', () => {
    render(
      <JobsExplorerTable
        jobsData={{ total: 0, jobs: [] }}
        jobsLoading={false}
        search="xyz"
        onSearchChange={vi.fn()}
        source=""
        onSourceChange={vi.fn()}
        remoteOnly={false}
        onRemoteOnlyChange={vi.fn()}
        onSkillToggle={vi.fn()}
        offset={0}
        limit={12}
        onPrevPage={vi.fn()}
        onNextPage={vi.fn()}
      />
    );

    expect(screen.getByText(/no jobs match the current filters/i)).toBeInTheDocument();
  });
});