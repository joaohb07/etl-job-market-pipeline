import { render, screen } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { describe, it, expect, vi } from 'vitest';
import PipelineScheduleCard from '../components/PipelineScheduleCard';

describe('<PipelineScheduleCard />', () => {
  it('triggers onIntervalChange with numeric seconds and toggles Pause/Resume', async () => {
    const user = userEvent.setup();
    const onIntervalChange = vi.fn();
    const onToggleMode = vi.fn();

    render(
      <PipelineScheduleCard
        mode="scheduled"
        intervalSeconds={21600}
        saving={false}
        feedback="Schedule saved"
        onIntervalChange={onIntervalChange}
        onToggleMode={onToggleMode}
      />
    );

    expect(screen.getByText('ACTIVE')).toBeInTheDocument();
    expect(screen.getByText('Schedule saved')).toHaveClass('text-emerald-400');

    await user.selectOptions(screen.getByLabelText(/execution frequency/i), '3600');
    expect(onIntervalChange).toHaveBeenCalledWith(3600);

    await user.click(screen.getByRole('button', { name: /pause/i }));
    expect(onToggleMode).toHaveBeenCalledTimes(1);
  });

  it('shows PAUSED state, Resume button, and error styling on failure feedback', () => {
    render(
      <PipelineScheduleCard
        mode="paused"
        intervalSeconds={3600}
        saving={true}
        feedback="Failed to save"
        onIntervalChange={vi.fn()}
        onToggleMode={vi.fn()}
      />
    );

    expect(screen.getByText('PAUSED')).toBeInTheDocument();
    expect(screen.getByRole('button', { name: /resume/i })).toBeDisabled();
    expect(screen.getByLabelText(/execution frequency/i)).toBeDisabled();
    expect(screen.getByText('Failed to save')).toHaveClass('text-rose-400');
  });
});