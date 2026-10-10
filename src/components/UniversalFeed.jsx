import React, { useState, useMemo } from 'react';
import DetailDrawer from './DetailDrawer';

/**
 * Universal Feed component for browsing across all active workflows:
 * SAM.gov federal contracts, USPTO patents, and future event streams.
 */
export function UniversalFeed({ items = [], onTriggerScan }) {
  const [activeWorkflow, setActiveWorkflow] = useState('all');
  const [tierFilter, setTierFilter] = useState('all'); // 'all' or 'tier_1'
  const [searchTerm, setSearchTerm] = useState('');
  const [selectedItem, setSelectedItem] = useState(null);

  // Filter items
  const filteredItems = useMemo(() => {
    return items.filter((item) => {
      // 1. Workflow filter
      if (activeWorkflow !== 'all' && item.workflow_id !== activeWorkflow) {
        return false;
      }

      // 2. Tier filter
      if (tierFilter === 'tier_1' && item.assigned_tier !== 'tier_1') {
        return false;
      }

      // 3. Search term
      if (searchTerm.trim()) {
        const query = searchTerm.toLowerCase();
        const inTitle = (item.title || '').toLowerCase().includes(query);
        const inSummary = (item.summary || '').toLowerCase().includes(query);
        const inWorkflow = (item.workflow_id || '').toLowerCase().includes(query);
        const inTier = (item.assigned_tier || '').toLowerCase().includes(query);
        return inTitle || inSummary || inWorkflow || inTier;
      }

      return true;
    });
  }, [items, activeWorkflow, tierFilter, searchTerm]);

  // Workflow counts
  const counts = useMemo(() => {
    return {
      all: items.length,
      sam: items.filter((i) => i.workflow_id === 'sam_gov_contracts').length,
      uspto: items.filter((i) => i.workflow_id === 'uspto_patents').length,
      tier1: items.filter((i) => i.assigned_tier === 'tier_1').length,
    };
  }, [items]);

  return (
    <div className="space-y-6">
      {/* KPI Counters */}
      <div className="grid grid-cols-2 md:grid-cols-4 gap-4">
        <div className="bg-slate-900 border border-slate-800 rounded-xl p-4">
          <div className="text-slate-400 text-xs font-medium uppercase tracking-wider">Total Opportunities</div>
          <div className="text-2xl font-bold text-white mt-1">{counts.all}</div>
        </div>
        <div className="bg-slate-900 border border-slate-800 rounded-xl p-4">
          <div className="text-slate-400 text-xs font-medium uppercase tracking-wider">🏛️ Federal Contracts</div>
          <div className="text-2xl font-bold text-blue-400 mt-1">{counts.sam}</div>
        </div>
        <div className="bg-slate-900 border border-slate-800 rounded-xl p-4">
          <div className="text-slate-400 text-xs font-medium uppercase tracking-wider">⚖️ Public Domain IP</div>
          <div className="text-2xl font-bold text-emerald-400 mt-1">{counts.uspto}</div>
        </div>
        <div className="bg-slate-900 border border-slate-800 rounded-xl p-4">
          <div className="text-slate-400 text-xs font-medium uppercase tracking-wider">💎 Tier 1 High Priority</div>
          <div className="text-2xl font-bold text-amber-300 mt-1">{counts.tier1}</div>
        </div>
      </div>

      {/* Control Bar: Workflow Tabs & Filters */}
      <div className="flex flex-col md:flex-row items-stretch md:items-center justify-between gap-3 bg-slate-900/80 p-3 rounded-xl border border-slate-800">
        {/* Workflow Filter Tabs */}
        <div className="flex items-center space-x-1 overflow-x-auto text-xs font-medium">
          <button
            onClick={() => setActiveWorkflow('all')}
            className={`px-3 py-1.5 rounded-lg transition whitespace-nowrap ${
              activeWorkflow === 'all'
                ? 'bg-slate-800 text-white font-semibold'
                : 'text-slate-400 hover:text-white'
            }`}
          >
            All Workflows ({counts.all})
          </button>
          <button
            onClick={() => setActiveWorkflow('sam_gov_contracts')}
            className={`px-3 py-1.5 rounded-lg transition whitespace-nowrap flex items-center space-x-1.5 ${
              activeWorkflow === 'sam_gov_contracts'
                ? 'bg-blue-600/30 text-blue-300 border border-blue-500/50 font-semibold'
                : 'text-slate-400 hover:text-white'
            }`}
          >
            <span>🏛️ SAM.gov Contracts</span>
            <span className="bg-slate-800 px-1.5 py-0.2 rounded text-[10px]">{counts.sam}</span>
          </button>
          <button
            onClick={() => setActiveWorkflow('uspto_patents')}
            className={`px-3 py-1.5 rounded-lg transition whitespace-nowrap flex items-center space-x-1.5 ${
              activeWorkflow === 'uspto_patents'
                ? 'bg-emerald-600/30 text-emerald-300 border border-emerald-500/50 font-semibold'
                : 'text-slate-400 hover:text-white'
            }`}
          >
            <span>⚖️ USPTO Patents</span>
            <span className="bg-slate-800 px-1.5 py-0.2 rounded text-[10px]">{counts.uspto}</span>
          </button>

          {/* Tier 1 Toggle */}
          <button
            onClick={() => setTierFilter(tierFilter === 'tier_1' ? 'all' : 'tier_1')}
            className={`ml-2 px-3 py-1.5 rounded-lg border transition whitespace-nowrap flex items-center space-x-1 ${
              tierFilter === 'tier_1'
                ? 'bg-amber-500/20 text-amber-300 border-amber-500/50 font-semibold'
                : 'border-slate-800 text-slate-400 hover:text-white'
            }`}
          >
            <span>💎 Tier 1 Only</span>
          </button>
        </div>

        {/* Search Input */}
        <div className="relative md:w-80">
          <input
            type="text"
            value={searchTerm}
            onChange={(e) => setSearchTerm(e.target.value)}
            placeholder="Search opportunities, NAICS, agencies..."
            className="w-full bg-slate-950 border border-slate-800 rounded-lg px-3 py-1.5 text-xs text-slate-200 placeholder-slate-500 focus:outline-none focus:border-blue-500"
          />
        </div>
      </div>

      {/* Opportunities Card Grid */}
      <div className="grid grid-cols-1 md:grid-cols-2 lg:grid-cols-3 gap-4">
        {filteredItems.length === 0 ? (
          <div className="col-span-full py-16 text-center text-slate-500 font-mono text-xs bg-slate-900/40 rounded-xl border border-slate-800/80">
            No records found matching current workflow filter. Use the scan buttons above to ingest opportunities.
          </div>
        ) : (
          filteredItems.map((item) => {
            const isSam = item.workflow_id === 'sam_gov_contracts';
            const isTier1 = item.assigned_tier === 'tier_1';

            return (
              <div
                key={item.id}
                onClick={() => setSelectedItem(item)}
                className="bg-slate-900 border border-slate-800 hover:border-slate-700 rounded-xl p-5 flex flex-col justify-between cursor-pointer hover:shadow-xl transition group relative"
              >
                <div className="space-y-3">
                  {/* Origin & Tier Badges */}
                  <div className="flex items-center justify-between gap-2">
                    {isSam ? (
                      <span className="bg-blue-950 text-blue-400 border border-blue-800 px-2 py-0.5 rounded text-[10px] font-mono font-semibold">
                        🏛️ SAM.GOV CONTRACT
                      </span>
                    ) : (
                      <span className="bg-emerald-950 text-emerald-400 border border-emerald-800 px-2 py-0.5 rounded text-[10px] font-mono font-semibold">
                        ⚖️ USPTO PATENT
                      </span>
                    )}

                    {isTier1 ? (
                      <span className="bg-amber-950 text-amber-300 border border-amber-800 px-2 py-0.5 rounded text-[10px] font-mono font-bold">
                        💎 TIER 1
                      </span>
                    ) : (
                      <span className="bg-slate-800 text-slate-400 px-2 py-0.5 rounded text-[10px] font-mono">
                        ⚙️ TIER 2
                      </span>
                    )}
                  </div>

                  <h3 className="font-bold text-sm text-white group-hover:text-blue-400 transition leading-snug line-clamp-2">
                    {item.title}
                  </h3>

                  <p className="text-xs text-slate-400 line-clamp-3 leading-relaxed">
                    {item.summary || 'Click to view full synthesis report and opportunity analysis.'}
                  </p>
                </div>

                <div className="pt-4 mt-4 border-t border-slate-800/80 flex items-center justify-between text-[11px] font-mono text-slate-500">
                  <span>{new Date(item.created_at).toLocaleDateString()}</span>
                  <span className="text-slate-400 group-hover:text-slate-200 transition">
                    View Analysis →
                  </span>
                </div>
              </div>
            );
          })
        )}
      </div>

      {/* Slide-over Detail Drawer */}
      <DetailDrawer
        item={selectedItem}
        isOpen={Boolean(selectedItem)}
        onClose={() => setSelectedItem(null)}
      />
    </div>
  );
}
export default UniversalFeed;
