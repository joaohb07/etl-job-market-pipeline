import { render, screen } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { describe, it, expect, vi } from 'vitest';
import TopSkillsChart from '../components/TopSkillsChart';

describe('<TopSkillsChart />', () => {
  const skills = [
    { skill: 'python', jobCount: 80 },
    { skill: 'docker', jobCount: 40 },
  ];

  it('renders empty state when not loading and topSkills is empty', () => {
    render(
      <TopSkillsChart
        loading={false}
        topSkills={[]}
        selectedSkill=""
        onSkillToggle={vi.fn()}
        onClearSkill={vi.fn()}
      />
    );

    expect(screen.getByText(/no gold skill aggregations found yet/i)).toBeInTheDocument();
  });

  it('calls onSkillToggle on bar click and renders clear pill when selected', async () => {
    const user = userEvent.setup();
    const onSkillToggle = vi.fn();
    const onClearSkill = vi.fn();

    render(
      <TopSkillsChart
        loading={false}
        topSkills={skills}
        selectedSkill="python"
        onSkillToggle={onSkillToggle}
        onClearSkill={onClearSkill}
      />
    );

    await user.click(screen.getByRole('button', { name: /docker\s*40 jobs/i }));
    expect(onSkillToggle).toHaveBeenCalledWith('docker');

    const clearBtn = screen.getByRole('button', { name: /filter: python/i });
    await user.click(clearBtn);
    expect(onClearSkill).toHaveBeenCalledTimes(1);
  });
});