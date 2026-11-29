import { render, screen } from '@testing-library/react';
import { describe, it, expect } from 'vitest';
import KpiGrid from '../components/KpiGrid';

describe('<KpiGrid />', () => {
  it('renders placeholders while loading', () => {
    render(<KpiGrid loading={true} kpis={null} />);
    expect(screen.getAllByText('—')).toHaveLength(4);
  });

  it('formats KPI metrics and EUR salaries when loaded', () => {
    render(
      <KpiGrid
        loading={false}
        kpis={{
          totalJobs: 1250,
          remoteJobs: 300,
          remoteSharePct: 24,
          avgSalaryMinEur: 55000,
          avgSalaryMaxEur: null,
        }}
      />
    );

    expect(screen.getByText('1,250')).toBeInTheDocument();
    expect(screen.getByText('24%')).toBeInTheDocument();
    expect(screen.getByText('300 remote positions')).toBeInTheDocument();
    expect(screen.getByText('€55,000')).toBeInTheDocument();
    expect(screen.getByText('N/A')).toBeInTheDocument();
  });
});