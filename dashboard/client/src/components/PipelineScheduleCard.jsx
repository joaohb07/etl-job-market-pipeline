import { Clock, PauseCircle, PlayCircle } from 'lucide-react';

export const SCHEDULE_OPTIONS = [
  { value: 3600, label: 'Every 1 hour' },
  { value: 10800, label: 'Every 3 hours' },
  { value: 21600, label: 'Every 6 hours (Default)' },
  { value: 43200, label: 'Every 12 hours' },
  { value: 86400, label: 'Every 24 hours' },
];

export default function PipelineScheduleCard({
  mode,
  intervalSeconds,
  saving,
  feedback,
  onIntervalChange,
  onToggleMode,
}) {
  const isErrorFeedback = feedback && feedback !== 'Schedule saved';

  return (
    <div className="bg-slate-900 border border-slate-800 rounded-xl p-5 space-y-3">
      <div className="flex items-center justify-between">
        <div className="flex items-center gap-2">
          <Clock className="w-4 h-4 text-indigo-400" />
          <h2 className="text-base font-semibold text-white">Pipeline Schedule</h2>
        </div>
        {feedback && (
          <span
            className={`text-[11px] font-medium ${
              isErrorFeedback ? 'text-rose-400' : 'text-emerald-400'
            }`}
          >
            {feedback}
          </span>
        )}
      </div>

      <p className="text-xs text-slate-400">
        Configure how often the PySpark ETL container automatically ingests new jobs.
      </p>

      <div className="space-y-2.5 pt-1">
        <div>
          <label
            htmlFor="schedule-frequency-select"
            className="block text-[11px] uppercase tracking-wider text-slate-400 mb-1"
          >
            Execution Frequency
          </label>
          <select
            id="schedule-frequency-select"
            value={intervalSeconds}
            disabled={saving}
            onChange={(e) => onIntervalChange(Number(e.target.value))}
            className="w-full px-3 py-2 text-xs bg-slate-950 border border-slate-700 rounded-lg text-slate-100 focus:outline-none focus:border-indigo-500"
          >
            {SCHEDULE_OPTIONS.map((opt) => (
              <option key={opt.value} value={opt.value}>
                {opt.label}
              </option>
            ))}
          </select>
        </div>

        <div className="flex items-center justify-between pt-1">
          <span className="text-xs text-slate-400">
            Scheduler State:{' '}
            <strong className={mode === 'scheduled' ? 'text-emerald-400' : 'text-amber-400'}>
              {mode === 'scheduled' ? 'ACTIVE' : 'PAUSED'}
            </strong>
          </span>

          <button
            type="button"
            onClick={onToggleMode}
            disabled={saving}
            className="inline-flex items-center gap-1.5 px-2.5 py-1.5 rounded-lg text-xs font-medium bg-slate-800 hover:bg-slate-700 border border-slate-700 text-slate-200 transition cursor-pointer"
          >
            {mode === 'scheduled' ? (
              <>
                <PauseCircle className="w-3.5 h-3.5 text-amber-400" />
                Pause
              </>
            ) : (
              <>
                <PlayCircle className="w-3.5 h-3.5 text-emerald-400" />
                Resume
              </>
            )}
          </button>
        </div>
      </div>
    </div>
  );
}