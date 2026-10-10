import React from 'react';

/**
 * DetailDrawer component for deep reading of synthesized intelligence reports,
 * supporting both USPTO patents, SAM.gov federal contracts, and future workflows.
 */
export function DetailDrawer({ item, isOpen, onClose }) {
  if (!isOpen || !item) return null;

  const isSamGov = item.workflow_id === 'sam_gov_contracts';
  const isUspto = item.workflow_id === 'uspto_patents';
  const isTier1 = item.assigned_tier === 'tier_1';

  return (
    <div className="fixed inset-0 z-50 overflow-hidden bg-black/70 backdrop-blur-sm flex justify-end transition-opacity">
      <div className="w-full max-w-3xl bg-slate-900 border-l border-slate-800 h-full flex flex-col shadow-2xl animate-in slide-in-from-right duration-200">
        
        {/* Drawer Header */}
        <div className="p-6 border-b border-slate-800 flex items-start justify-between bg-slate-950/60">
          <div className="space-y-2 pr-4">
            <div className="flex flex-wrap items-center gap-2">
              {/* Workflow Origin Badge */}
              {isSamGov && (
                <span className="px-2.5 py-0.5 rounded text-[11px] font-mono font-bold bg-blue-950 text-blue-400 border border-blue-800">
                  🏛️ SAM.GOV PROCUREMENT
                </span>
              )}
              {isUspto && (
                <span className="px-2.5 py-0.5 rounded text-[11px] font-mono font-bold bg-emerald-950 text-emerald-400 border border-emerald-800">
                  ⚖️ USPTO PUBLIC DOMAIN IP
                </span>
              )}

              {/* Tier Badge */}
              {isTier1 ? (
                <span className="px-2.5 py-0.5 rounded text-[11px] font-mono font-bold bg-amber-950 text-amber-300 border border-amber-800">
                  💎 TIER 1 HIGH PRIORITY
                </span>
              ) : (
                <span className="px-2.5 py-0.5 rounded text-[11px] font-mono font-medium bg-slate-800 text-slate-300 border border-slate-700">
                  ⚙️ {item.assigned_tier ? item.assigned_tier.toUpperCase() : 'TIER 2'}
                </span>
              )}

              {/* Event Type Badge */}
              <span className="px-2 py-0.5 rounded text-[10px] font-mono bg-slate-800/80 text-slate-400 border border-slate-700">
                {item.event_type}
              </span>
            </div>

            <h2 className="text-xl font-bold text-white leading-snug tracking-tight">
              {item.title}
            </h2>
          </div>

          <button
            onClick={onClose}
            className="text-slate-400 hover:text-white p-2 rounded-lg hover:bg-slate-800 transition"
            aria-label="Close Drawer"
          >
            ✕
          </button>
        </div>

        {/* Dynamic Action Bar */}
        <div className="px-6 py-3 border-b border-slate-800 bg-slate-900/90 flex flex-wrap items-center gap-2 text-xs font-mono">
          {/* SAM.gov Actions */}
          {isSamGov && (
            <>
              {item.artifacts?.sam_gov_url && (
                <a
                  href={item.artifacts.sam_gov_url}
                  target="_blank"
                  rel="noreferrer"
                  className="bg-blue-600 hover:bg-blue-500 text-white px-3 py-1.5 rounded-lg transition font-sans font-medium flex items-center space-x-1 shadow-sm"
                >
                  <span>View Notice on SAM.gov ↗</span>
                </a>
              )}
              {item.artifacts?.poc_email && (
                <a
                  href={`mailto:${item.artifacts.poc_email}`}
                  className="bg-slate-800 hover:bg-slate-700 text-blue-300 px-3 py-1.5 rounded-lg border border-slate-700 transition"
                >
                  ✉️ Email Contracting Officer
                </a>
              )}
              {item.artifacts?.naics_code && (
                <span className="bg-slate-800 text-slate-300 px-2.5 py-1.5 rounded-lg border border-slate-700">
                  NAICS: {item.artifacts.naics_code}
                </span>
              )}
              {item.artifacts?.set_aside && (
                <span className="bg-slate-800 text-amber-300 px-2.5 py-1.5 rounded-lg border border-slate-700">
                  Set-Aside: {item.artifacts.set_aside}
                </span>
              )}
            </>
          )}

          {/* USPTO Actions */}
          {isUspto && (
            <>
              {item.artifacts?.google_patents && (
                <a
                  href={item.artifacts.google_patents}
                  target="_blank"
                  rel="noreferrer"
                  className="bg-emerald-600 hover:bg-emerald-500 text-white px-3 py-1.5 rounded-lg transition font-sans font-medium flex items-center space-x-1 shadow-sm"
                >
                  <span>Google Patents ↗</span>
                </a>
              )}
              {item.artifacts?.uspto_url && (
                <a
                  href={item.artifacts.uspto_url}
                  target="_blank"
                  rel="noreferrer"
                  className="bg-slate-800 hover:bg-slate-700 text-emerald-300 px-3 py-1.5 rounded-lg border border-slate-700 transition"
                >
                  USPTO Portal ↗
                </a>
              )}
            </>
          )}

          {/* Attachments if any */}
          {item.artifacts?.attachments && item.artifacts.attachments.length > 0 && (
            item.artifacts.attachments.map((att, idx) => (
              <a
                key={idx}
                href={att.url}
                target="_blank"
                rel="noreferrer"
                className="bg-slate-800 hover:bg-slate-700 text-slate-300 px-2.5 py-1.5 rounded-lg border border-slate-700"
              >
                📎 {att.title}
              </a>
            ))
          )}
        </div>

        {/* Drawer Body */}
        <div className="flex-1 overflow-y-auto p-6 space-y-6 text-sm text-slate-300">
          {/* Executive Summary Card */}
          {item.summary && (
            <div className="bg-slate-950 border border-slate-800/80 p-4 rounded-xl text-slate-200 text-xs italic leading-relaxed border-l-4 border-l-blue-500">
              <span className="font-semibold not-italic text-slate-400 block mb-1 uppercase tracking-wider text-[10px]">
                Executive Summary
              </span>
              {item.summary}
            </div>
          )}

          {/* Render Markdown Synthesis */}
          <div className="prose prose-invert prose-blue max-w-none text-xs leading-relaxed space-y-4">
            {item.rich_content_markdown ? (
              <div
                dangerouslySetInnerHTML={{
                  __html: window.marked
                    ? window.marked.parse(item.rich_content_markdown)
                    : item.rich_content_markdown,
                }}
              />
            ) : (
              <p className="text-slate-500 italic">No detailed synthesis report generated yet.</p>
            )}
          </div>
        </div>

        {/* Drawer Footer */}
        <div className="p-4 border-t border-slate-800 bg-slate-950 flex items-center justify-between text-xs text-slate-500 font-mono">
          <span>Record ID: {item.id}</span>
          <button
            onClick={onClose}
            className="bg-slate-800 hover:bg-slate-700 text-slate-200 px-4 py-1.5 rounded-lg transition font-medium"
          >
            Close
          </button>
        </div>
      </div>
    </div>
  );
}
export default DetailDrawer;
