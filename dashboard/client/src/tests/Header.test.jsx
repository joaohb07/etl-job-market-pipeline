import { render, screen } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { describe, it, expect, vi } from 'vitest';
import Header from '../components/Header';

describe('<Header />', () => {
  it('renders snapshot timestamp and hides badge when unreadCount is 0', () => {
    render(
      <Header
        activeTab="analytics"
        onTabChange={vi.fn()}
        unreadCount={0}
        latestRunTimestamp="2026-11-29T11-33-27Z"
        onRefresh={vi.fn()}
      />
    );

    expect(screen.getByText('2026-11-29T11-33-27Z')).toBeInTheDocument();
    expect(screen.queryByText('0')).not.toBeInTheDocument();
  });

  it('displays unread badge and triggers tab switch and refresh callbacks', async () => {
    const user = userEvent.setup();
    const onTabChange = vi.fn();
    const onRefresh = vi.fn();

    render(
      <Header
        activeTab="analytics"
        onTabChange={onTabChange}
        unreadCount={4}
        latestRunTimestamp={null}
        onRefresh={onRefresh}
      />
    );

    expect(screen.getByText('No partition')).toBeInTheDocument();
    expect(screen.getByText('4')).toBeInTheDocument();

    await user.click(screen.getByRole('button', { name: /notifications/i }));
    expect(onTabChange).toHaveBeenCalledWith('notifications');

    await user.click(screen.getByRole('button', { name: /refresh/i }));
    expect(onRefresh).toHaveBeenCalledTimes(1);
  });
});