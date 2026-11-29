import { render, screen } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { describe, it, expect, vi } from 'vitest';
import ObservabilityCard from '../components/ObservabilityCard';

describe('<ObservabilityCard />', () => {
  it('renders healthy ETL and connected RabbitMQ telemetry', async () => {
    const user = userEvent.setup();
    const onViewFeed = vi.fn();

    render(
      <ObservabilityCard
        etl={{
          status: 'SUCCESS',
          total_pipeline_duration_ms: 18450,
          silver: { duplicates_removed: 2, rows_dropped: 1 },
        }}
        bus={{
          brokerConnected: true,
          stats: { processed: 12, retried: 1, deadLettered: 0 },
        }}
        onViewFeed={onViewFeed}
      />
    );

    expect(screen.getByText('SUCCESS')).toBeInTheDocument();
    expect(screen.getByText('18.4s')).toBeInTheDocument();
    expect(screen.getByText('2 / 1')).toBeInTheDocument();
    expect(screen.getByText('CONNECTED')).toBeInTheDocument();
    expect(screen.getByText('12 / 1 / 0')).toBeInTheDocument();

    await user.click(screen.getByRole('button', { name: /view feed/i }));
    expect(onViewFeed).toHaveBeenCalledTimes(1);
  });

  it('renders fallback states when telemetry is unavailable', () => {
    render(<ObservabilityCard etl={null} bus={null} onViewFeed={vi.fn()} />);

    expect(screen.getByText('UNKNOWN')).toBeInTheDocument();
    expect(screen.getByText('OFFLINE')).toBeInTheDocument();
    expect(screen.getByText('0 / 0 / 0')).toBeInTheDocument();
  });
});