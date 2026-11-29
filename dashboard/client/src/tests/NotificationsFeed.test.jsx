import { render, screen } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { describe, it, expect, vi } from 'vitest';
import NotificationsFeed from '../components/NotificationsFeed';

describe('<NotificationsFeed />', () => {
  it('disables action buttons and shows empty state when there are no notifications', () => {
    render(
      <NotificationsFeed
        unreadCount={0}
        notifications={[]}
        bus={{ brokerConnected: false, stats: { processed: 0, retried: 0, deadLettered: 0 } }}
        onMarkAllRead={vi.fn()}
        onClearNotifications={vi.fn()}
      />
    );

    expect(screen.getByText(/no pipeline notifications yet/i)).toBeInTheDocument();
    expect(screen.getByRole('button', { name: /mark all read/i })).toBeDisabled();
    expect(screen.getByRole('button', { name: /clear feed/i })).toBeDisabled();
  });

  it('renders notification items with NEW badge and triggers action callbacks', async () => {
    const user = userEvent.setup();
    const onMarkAllRead = vi.fn();
    const onClearNotifications = vi.fn();

    render(
      <NotificationsFeed
        unreadCount={1}
        notifications={[
          {
            id: 'n1',
            severity: 'error',
            title: 'ETL Run Failed',
            summary: 'Upstream API timeout.',
            type: 'etl.pipeline.failed',
            read: false,
            attempts: 3,
            createdAt: '2026-11-29T12:00:00Z',
            metrics: { sources: ['remotive'] },
          },
        ]}
        bus={{ brokerConnected: true, stats: { processed: 5, retried: 2, deadLettered: 1 } }}
        onMarkAllRead={onMarkAllRead}
        onClearNotifications={onClearNotifications}
      />
    );

    expect(screen.getByText('ETL Run Failed')).toBeInTheDocument();
    expect(screen.getByText('NEW')).toBeInTheDocument();
    expect(screen.getByText('Attempt #3')).toBeInTheDocument();

    await user.click(screen.getByRole('button', { name: /mark all read/i }));
    expect(onMarkAllRead).toHaveBeenCalledTimes(1);

    await user.click(screen.getByRole('button', { name: /clear feed/i }));
    expect(onClearNotifications).toHaveBeenCalledTimes(1);
  });
});