import { AlertTriangle, Bell, CheckCheck, CheckCircle2, Trash2, XCircle } from 'lucide-react';
import { formatDateTime } from '../utils/formatters';

export default function NotificationsFeed({
  unreadCount,
  notifications = [],
  bus,
  onMarkAllRead,
  onClearNotifications,
}) {
  return (
    <main className="max-w-5xl mx-auto px-4 sm:px-6 py-6 space-y-6">
      <div className="bg-slate-900 border border-slate-800 rounded-xl p-5 flex flex-col sm:flex-row sm:items-center justify-between gap-4">
        <div>
          <div className="flex items-center gap-2">
            <Bell className="w-4 h-4 text-indigo-400" />
            <h2 className="text-base font-semibold text-white">
              Pipeline Event & Notification Feed
            </h2>
          </div>
          <p className="text-xs text-slate-400 mt-1">
            Consumed asynchronously via RabbitMQ topic exchange (
            <span className="font-mono text-slate-300">job_market.events</span>) with exponential
            retry & DLQ protection.
          </p>
        </div>

        <div className="flex flex-wrap items-center gap-2">
          <button
            type="button"
            onClick={onMarkAllRead}
            disabled={unreadCount === 0}
            className="inline-flex items-center gap-1.5 px-3 py-1.5 rounded-lg text-xs font-medium bg-slate-800 hover:bg-slate-700 disabled:opacity-40 border border-slate-700 text-slate-200 transition cursor-pointer disabled:cursor-not-allowed"
          >
            <CheckCheck className="w-3.5 h-3.5 text-emerald-400" />
            Mark all read
          </button>

          <button
            type="button"
            onClick={onClearNotifications}
            disabled={notifications.length === 0}
            className="inline-flex items-center gap-1.5 px-3 py-1.5 rounded-lg text-xs font-medium bg-slate-800 hover:bg-rose-950/60 disabled:opacity-40 border border-slate-700 hover:border-rose-800 text-slate-300 hover:text-rose-300 transition cursor-pointer disabled:cursor-not-allowed"
          >
            <Trash2 className="w-3.5 h-3.5" />
            Clear feed
          </button>
        </div>
      </div>

      <div className="grid grid-cols-2 sm:grid-cols-4 gap-4">
        <div className="bg-slate-900 border border-slate-800 rounded-xl p-4">
          <div className="text-[11px] uppercase tracking-wider text-slate-400">Broker Status</div>
          <div
            className={`mt-1 text-lg font-bold ${
              bus?.brokerConnected ? 'text-emerald-400' : 'text-amber-400'
            }`}
          >
            {bus?.brokerConnected ? 'CONNECTED' : 'OFFLINE'}
          </div>
        </div>
        <div className="bg-slate-900 border border-slate-800 rounded-xl p-4">
          <div className="text-[11px] uppercase tracking-wider text-slate-400">Delivered</div>
          <div className="mt-1 text-lg font-bold text-white font-mono">
            {bus?.stats?.processed ?? 0}
          </div>
        </div>
        <div className="bg-slate-900 border border-slate-800 rounded-xl p-4">
          <div className="text-[11px] uppercase tracking-wider text-slate-400">Retried</div>
          <div className="mt-1 text-lg font-bold text-amber-300 font-mono">
            {bus?.stats?.retried ?? 0}
          </div>
        </div>
        <div className="bg-slate-900 border border-slate-800 rounded-xl p-4">
          <div className="text-[11px] uppercase tracking-wider text-slate-400">
            Dead-Lettered (DLQ)
          </div>
          <div className="mt-1 text-lg font-bold text-rose-400 font-mono">
            {bus?.stats?.deadLettered ?? 0}
          </div>
        </div>
      </div>

      <div className="space-y-3">
        {notifications.length === 0 ? (
          <div className="bg-slate-900 border border-slate-800 rounded-xl py-14 px-6 text-center">
            <Bell className="w-8 h-8 text-slate-600 mx-auto mb-3" />
            <p className="text-sm font-medium text-slate-300">No pipeline notifications yet</p>
            <p className="text-xs text-slate-500 mt-1">
              Notifications will appear here automatically each time the ETL container finishes or
              reports an error.
            </p>
          </div>
        ) : (
          notifications.map((item) => {
            const isError = item.severity === 'error';
            const isWarning = item.severity === 'warning';

            return (
              <div
                key={item.id}
                className={`rounded-xl border p-4 transition ${
                  !item.read
                    ? 'bg-slate-900 border-indigo-500/50 shadow-sm'
                    : 'bg-slate-900/70 border-slate-800'
                }`}
              >
                <div className="flex items-start justify-between gap-4">
                  <div className="flex items-start gap-3">
                    <div className="mt-0.5">
                      {isError ? (
                        <XCircle className="w-5 h-5 text-rose-400" />
                      ) : isWarning ? (
                        <AlertTriangle className="w-5 h-5 text-amber-400" />
                      ) : (
                        <CheckCircle2 className="w-5 h-5 text-emerald-400" />
                      )}
                    </div>

                    <div className="space-y-1">
                      <div className="flex flex-wrap items-center gap-2">
                        <span className="text-sm font-semibold text-white">{item.title}</span>
                        {!item.read && (
                          <span className="px-2 py-0.5 rounded-full text-[10px] font-semibold bg-indigo-500/20 text-indigo-300 border border-indigo-500/40">
                            NEW
                          </span>
                        )}
                        <span className="px-2 py-0.5 rounded text-[11px] font-mono bg-slate-950 text-slate-400 border border-slate-800">
                          {item.type}
                        </span>
                      </div>

                      <p className="text-xs text-slate-300 leading-relaxed">{item.summary}</p>

                      {Array.isArray(item.metrics?.sources) &&
                        item.metrics.sources.length > 0 && (
                          <div className="flex flex-wrap gap-1.5 pt-1">
                            {item.metrics.sources.map((src) => (
                              <span
                                key={src}
                                className="px-2 py-0.5 rounded bg-slate-950 border border-slate-800 text-[11px] font-mono text-slate-400"
                              >
                                {src}
                              </span>
                            ))}
                          </div>
                        )}
                    </div>
                  </div>

                  <div className="text-right shrink-0">
                    <div className="text-xs text-slate-400 font-mono">
                      {formatDateTime(item.createdAt)}
                    </div>
                    <div className="text-[11px] text-slate-500 mt-0.5">
                      Attempt #{item.attempts || 1}
                    </div>
                  </div>
                </div>
              </div>
            );
          })
        )}
      </div>
    </main>
  );
}