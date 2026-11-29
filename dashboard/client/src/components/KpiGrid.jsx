import { Activity, Briefcase, Globe, Sparkles } from 'lucide-react';
import { formatEur } from '../utils/formatters';

export default function KpiGrid({ loading, kpis }) {
  return (
    <section className="grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-4 gap-4">
      <div className="bg-slate-900 border border-slate-800 rounded-xl p-5">
        <div className="flex items-center justify-between text-slate-400 text-xs uppercase tracking-wider">
          <span>Valid Silver Jobs</span>
          <Briefcase className="w-4 h-4 text-indigo-400" />
        </div>
        <div className="mt-2 text-3xl font-bold text-white">
          {loading ? '—' : (kpis?.totalJobs ?? 0).toLocaleString('en-US')}
        </div>
        <p className="mt-1 text-xs text-slate-500">Deduplicated & schema-validated</p>
      </div>

      <div className="bg-slate-900 border border-slate-800 rounded-xl p-5">
        <div className="flex items-center justify-between text-slate-400 text-xs uppercase tracking-wider">
          <span>Remote Opportunities</span>
          <Globe className="w-4 h-4 text-emerald-400" />
        </div>
        <div className="mt-2 text-3xl font-bold text-emerald-400">
          {loading ? '—' : `${kpis?.remoteSharePct ?? 0}%`}
        </div>
        <p className="mt-1 text-xs text-slate-500">
          {(kpis?.remoteJobs ?? 0).toLocaleString('en-US')} remote positions
        </p>
      </div>

      <div className="bg-slate-900 border border-slate-800 rounded-xl p-5">
        <div className="flex items-center justify-between text-slate-400 text-xs uppercase tracking-wider">
          <span>Avg Min Salary (EUR)</span>
          <Sparkles className="w-4 h-4 text-amber-400" />
        </div>
        <div className="mt-2 text-3xl font-bold text-white">
          {loading ? '—' : formatEur(kpis?.avgSalaryMinEur)}
        </div>
        <p className="mt-1 text-xs text-slate-500">Normalized via Frankfurter FX</p>
      </div>

      <div className="bg-slate-900 border border-slate-800 rounded-xl p-5">
        <div className="flex items-center justify-between text-slate-400 text-xs uppercase tracking-wider">
          <span>Avg Max Salary (EUR)</span>
          <Activity className="w-4 h-4 text-sky-400" />
        </div>
        <div className="mt-2 text-3xl font-bold text-white">
          {loading ? '—' : formatEur(kpis?.avgSalaryMaxEur)}
        </div>
        <p className="mt-1 text-xs text-slate-500">Across disclosed salary bands</p>
      </div>
    </section>
  );
}