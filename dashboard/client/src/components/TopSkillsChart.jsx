export default function TopSkillsChart({
  loading,
  topSkills = [],
  selectedSkill,
  onSkillToggle,
  onClearSkill,
}) {
  const maxSkillCount = topSkills[0]?.jobCount || 1;

  return (
    <div className="lg:col-span-2 bg-slate-900 border border-slate-800 rounded-xl p-5">
      <div className="flex items-center justify-between mb-4">
        <div>
          <h2 className="text-base font-semibold text-white">
            Top In-Demand Tech Skills (Gold Layer)
          </h2>
          <p className="text-xs text-slate-400">
            Click any skill bar to filter the Silver jobs table below
          </p>
        </div>
        {selectedSkill && (
          <button
            type="button"
            onClick={onClearSkill}
            className="text-xs px-2.5 py-1 rounded-full bg-indigo-500/20 text-indigo-300 border border-indigo-500/40 hover:bg-indigo-500/30 cursor-pointer"
          >
            Filter: {selectedSkill} ✕
          </button>
        )}
      </div>

      <div className="space-y-2.5">
        {topSkills.map((item) => {
          const pct = Math.max(4, Math.round((item.jobCount / maxSkillCount) * 100));
          const isSelected = selectedSkill === item.skill;
          return (
            <button
              type="button"
              key={item.skill}
              onClick={() => onSkillToggle(item.skill)}
              className={`w-full text-left group rounded-lg p-1.5 transition cursor-pointer ${
                isSelected
                  ? 'bg-indigo-500/15 ring-1 ring-indigo-500/50'
                  : 'hover:bg-slate-800/60'
              }`}
            >
              <div className="flex justify-between text-xs mb-1">
                <span className="font-mono font-medium text-slate-200 group-hover:text-white">
                  {item.skill}
                </span>
                <span className="text-slate-400">{item.jobCount} jobs</span>
              </div>
              <div className="w-full h-2 bg-slate-800 rounded-full overflow-hidden">
                <div
                  className={`h-full rounded-full transition-all duration-500 ${
                    isSelected
                      ? 'bg-indigo-400'
                      : 'bg-indigo-500/80 group-hover:bg-indigo-400'
                  }`}
                  style={{ width: `${pct}%` }}
                />
              </div>
            </button>
          );
        })}
        {!loading && topSkills.length === 0 && (
          <p className="text-sm text-slate-500 py-8 text-center">
            No Gold skill aggregations found yet. Run the ETL container first.
          </p>
        )}
      </div>
    </div>
  );
}