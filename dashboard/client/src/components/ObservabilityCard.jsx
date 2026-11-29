import { CheckCircle2, Server, XCircle } from 'lucide-react';

export default function ObservabilityCard({ etl, bus, onViewFeed }) {
  return (
    <div className="bg-slate-900 border border-slate-800 rounded-xl p-5 space-y-4">
      <div className="flex items-center justify-between">
        <div className="flex items-center gap-2">
          <Server className="w-4 h-4 text-indigo-400" />
          <h2 className="text-base font-semibold text-white">Pipeline & Event Bus</h2>
        </div>
        <button
          type="button"
          onClick={onViewFeed}
          className="text-xs text-indigo-400 hover:text-indigo-300 cursor-pointer"
        >
          View feed →
        </button>
      </div>

      <div className="p-3 rounded-lg bg-slate-950/70 border border-slate-800 space-y-1.5 text-xs">
        <div className="flex items-center justify-between">
          <span className="text-slate-400">PySpark ETL Status</span>
          {etl?.status === 'SUCCESS' ? (
            <span className="inline-flex items-center gap-1 text-emerald-400 font-medium">
              <CheckCircle2 className="w-3.5 h-3.5" /> SUCCESS
            </span>
          ) : (
            <span className="inline-flex items-center gap-1 text-rose-400 font-medium">
              <XCircle className="w-3.5 h-3.5" /> {etl?.status || 'UNKNOWN'}
            </span>
          )}
        </div>
        <div className="flex justify-between text-slate-400">
          <span>Execution Duration</span>
          <span className="text-slate-200 font-mono">
            {etl?.total_pipeline_duration_ms
              ? `${(etl.total_pipeline_duration_ms / 1000).toFixed(1)}s`
              : '—'}
          </span>
        </div>
        <div className="flex justify-between text-slate-400">
          <span>Duplicates / Dropped</span>
          <span className="text-slate-200 font-mono">
            {etl?.silver ? `${etl.silver.duplicates_removed} / ${etl.silver.rows_dropped}` : '—'}
          </span>
        </div>
      </div>

      <div className="p-3 rounded-lg bg-slate-950/70 border border-slate-800 space-y-1.5 text-xs">
        <div className="flex items-center justify-between">
          <span className="text-slate-400">RabbitMQ Event Worker</span>
          <span
            className={`font-medium ${
              bus?.brokerConnected ? 'text-emerald-400' : 'text-amber-400'
            }`}
          >
            {bus?.brokerConnected ? 'CONNECTED' : 'OFFLINE'}
          </span>
        </div>
        <div className="flex justify-between text-slate-400">
          <span>Delivered / Retried / DLQ</span>
          <span className="text-slate-200 font-mono">
            {bus?.stats
              ? `${bus.stats.processed} / ${bus.stats.retried} / ${bus.stats.deadLettered}`
              : '0 / 0 / 0'}
          </span>
        </div>
      </div>
    </div>
  );
}