import { ExternalLink, Filter, Search } from 'lucide-react';
import { formatEur } from '../utils/formatters';

export default function JobsExplorerTable({
  jobsData,
  jobsLoading,
  search,
  onSearchChange,
  source,
  onSourceChange,
  remoteOnly,
  onRemoteOnlyChange,
  onSkillToggle,
  offset,
  limit,
  onPrevPage,
  onNextPage,
}) {
  return (
    <section className="bg-slate-900 border border-slate-800 rounded-xl overflow-hidden">
      <div className="p-5 border-b border-slate-800 flex flex-col md:flex-row md:items-center justify-between gap-4">
        <div>
          <h2 className="text-base font-semibold text-white">
            Silver Layer Job Explorer ({jobsData.total.toLocaleString()} matches)
          </h2>
          <p className="text-xs text-slate-400">
            Queried directly from partitioned Parquet via DuckDB
          </p>
        </div>

        <div className="flex flex-wrap items-center gap-2.5">
          <div className="relative">
            <Search className="w-4 h-4 text-slate-500 absolute left-3 top-1/2 -translate-y-1/2" />
            <input
              type="text"
              value={search}
              onChange={(e) => onSearchChange(e.target.value)}
              placeholder="Search title, company, location..."
              className="pl-9 pr-3 py-1.5 text-xs bg-slate-950 border border-slate-700 rounded-lg text-slate-100 placeholder-slate-500 focus:outline-none focus:border-indigo-500 w-60"
            />
          </div>

          <div className="inline-flex items-center gap-1.5 bg-slate-950 border border-slate-700 rounded-lg px-2.5 py-1.5">
            <Filter className="w-3.5 h-3.5 text-slate-400" />
            <select
              aria-label="Filter by source"
              value={source}
              onChange={(e) => onSourceChange(e.target.value)}
              className="bg-transparent text-xs text-slate-200 focus:outline-none"
            >
              <option value="">All Sources</option>
              <option value="remotive">Remotive</option>
              <option value="arbeitnow">Arbeitnow</option>
            </select>
          </div>

          <label className="inline-flex items-center gap-2 text-xs text-slate-300 bg-slate-950 border border-slate-700 rounded-lg px-3 py-1.5 cursor-pointer select-none">
            <input
              type="checkbox"
              checked={remoteOnly}
              onChange={(e) => onRemoteOnlyChange(e.target.checked)}
              className="rounded border-slate-600 text-indigo-500 focus:ring-0"
            />
            Remote only
          </label>
        </div>
      </div>

      <div className="overflow-x-auto">
        <table className="w-full text-left border-collapse">
          <thead>
            <tr className="bg-slate-950/60 border-b border-slate-800 text-[11px] uppercase tracking-wider text-slate-400">
              <th className="py-3 px-4">Role & Company</th>
              <th className="py-3 px-4">Source</th>
              <th className="py-3 px-4">Location</th>
              <th className="py-3 px-4">Salary (EUR)</th>
              <th className="py-3 px-4">Normalized Skills</th>
              <th className="py-3 px-4 text-right">Link</th>
            </tr>
          </thead>
          <tbody className="divide-y divide-slate-800/80 text-xs">
            {jobsLoading ? (
              <tr>
                <td colSpan={6} className="py-10 text-center text-slate-500">
                  Querying Parquet partitions...
                </td>
              </tr>
            ) : jobsData.jobs.length === 0 ? (
              <tr>
                <td colSpan={6} className="py-10 text-center text-slate-500">
                  No jobs match the current filters.
                </td>
              </tr>
            ) : (
              jobsData.jobs.map((job) => (
                <tr key={job.jobId} className="hover:bg-slate-800/40 transition">
                  <td className="py-3 px-4">
                    <div className="font-medium text-slate-100">{job.title}</div>
                    <div className="text-slate-400">{job.company}</div>
                  </td>
                  <td className="py-3 px-4">
                    <span className="px-2 py-0.5 rounded-full text-[11px] font-medium capitalize bg-slate-800 text-slate-300 border border-slate-700">
                      {job.source}
                    </span>
                  </td>
                  <td className="py-3 px-4 text-slate-300">
                    <div>{job.location || 'Unspecified'}</div>
                    {job.isRemote && (
                      <span className="inline-block mt-0.5 text-[10px] font-semibold px-1.5 py-0.2 rounded bg-emerald-500/15 text-emerald-400 border border-emerald-500/30">
                        REMOTE
                      </span>
                    )}
                  </td>
                  <td className="py-3 px-4 font-mono text-slate-200">
                    {job.salaryMinEur || job.salaryMaxEur ? (
                      <span>
                        {formatEur(job.salaryMinEur)} – {formatEur(job.salaryMaxEur)}
                      </span>
                    ) : (
                      <span className="text-slate-500">{job.salaryRaw || 'Not disclosed'}</span>
                    )}
                  </td>
                  <td className="py-3 px-4">
                    <div className="flex flex-wrap gap-1 max-w-xs">
                      {(job.skills || []).slice(0, 5).map((sk) => (
                        <button
                          type="button"
                          key={sk}
                          onClick={() => onSkillToggle(sk)}
                          className="px-1.5 py-0.5 rounded bg-indigo-500/10 text-indigo-300 border border-indigo-500/20 hover:bg-indigo-500/25 font-mono text-[10px] cursor-pointer"
                        >
                          {sk}
                        </button>
                      ))}
                    </div>
                  </td>
                  <td className="py-3 px-4 text-right">
                    {job.url ? (
                      <a
                        href={job.url}
                        target="_blank"
                        rel="noreferrer"
                        className="inline-flex items-center gap-1 text-indigo-400 hover:text-indigo-300 font-medium"
                      >
                        Apply <ExternalLink className="w-3 h-3" />
                      </a>
                    ) : (
                      '—'
                    )}
                  </td>
                </tr>
              ))
            )}
          </tbody>
        </table>
      </div>

      <div className="px-5 py-3 bg-slate-950/50 border-t border-slate-800 flex items-center justify-between text-xs text-slate-400">
        <span>
          Showing {jobsData.total === 0 ? 0 : offset + 1}–
          {Math.min(offset + limit, jobsData.total)} of {jobsData.total}
        </span>
        <div className="flex gap-2">
          <button
            type="button"
            disabled={offset === 0}
            onClick={onPrevPage}
            className="px-3 py-1 rounded bg-slate-800 hover:bg-slate-700 disabled:opacity-40 text-slate-200 cursor-pointer disabled:cursor-not-allowed"
          >
            Previous
          </button>
          <button
            type="button"
            disabled={offset + limit >= jobsData.total}
            onClick={onNextPage}
            className="px-3 py-1 rounded bg-slate-800 hover:bg-slate-700 disabled:opacity-40 text-slate-200 cursor-pointer disabled:cursor-not-allowed"
          >
            Next
          </button>
        </div>
      </div>
    </section>
  );
}