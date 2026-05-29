import React, { useState, useEffect, useCallback } from 'react';
import { LineChart, Line, XAxis, YAxis, CartesianGrid, Tooltip, ResponsiveContainer, AreaChart, Area, PieChart, Pie, Cell } from 'recharts';

interface SyncMetrics {
  last_lsn: string;
  processed_count: number;
  queue_size: number;
  last_processed_at: string;
  sync_latency_ms: number;
  errors_count: number;
}

interface BidirectionalMetrics {
  pg_to_neo4j_count: number;
  neo4j_to_pg_count: number;
  total_conflicts: number;
  pg_wins: number;
  neo4j_wins: number;
  last_conflict_time: string;
  conflict_stats: {
    total_conflicts: number;
    pg_wins: number;
    neo4j_wins: number;
    last_24h: number;
  };
}

interface ConflictLog {
  id: number;
  table_name: string;
  record_id: number;
  field_name: string;
  pg_value: string;
  neo4j_value: string;
  pg_timestamp: string;
  neo4j_timestamp: string;
  resolution_strategy: string;
  winner_source: string;
  resolved_at: string;
  resolved_value: string;
}

interface HistoryPoint {
  time: string;
  latency: number;
  queueSize: number;
  processed: number;
}

const API_BASE_URL = 'http://localhost:8080';

const Dashboard: React.FC = () => {
  const [metrics, setMetrics] = useState<SyncMetrics | null>(null);
  const [bidirMetrics, setBidirMetrics] = useState<BidirectionalMetrics | null>(null);
  const [conflictLogs, setConflictLogs] = useState<ConflictLog[]>([]);
  const [conflictTotal, setConflictTotal] = useState(0);
  const [history, setHistory] = useState<HistoryPoint[]>([]);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);
  const [syncStatus, setSyncStatus] = useState<'healthy' | 'warning' | 'critical'>('healthy');
  const [activeTab, setActiveTab] = useState<'overview' | 'conflicts'>('overview');
  const [conflictPage, setConflictPage] = useState(0);
  const PAGE_SIZE = 10;

  const fetchMetrics = useCallback(async () => {
    try {
      const response = await fetch(`${API_BASE_URL}/api/metrics`);
      if (!response.ok) {
        throw new Error(`HTTP error! status: ${response.status}`);
      }
      const data = await response.json();
      
      if (data.cdc) {
        setMetrics(data.cdc);
      } else {
        setMetrics(data);
      }
      
      if (data.bidirectional) {
        setBidirMetrics(data.bidirectional);
      }

      setError(null);

      const now = new Date();
      const timeStr = `${now.getHours().toString().padStart(2, '0')}:${now.getMinutes().toString().padStart(2, '0')}:${now.getSeconds().toString().padStart(2, '0')}`;
      
      const cdcData = data.cdc || data;
      setHistory(prev => {
        const newPoint: HistoryPoint = {
          time: timeStr,
          latency: cdcData.sync_latency_ms || 0,
          queueSize: cdcData.queue_size || 0,
          processed: cdcData.processed_count || 0
        };
        const updated = [...prev, newPoint];
        return updated.slice(-60);
      });

      const queueSize = cdcData.queue_size || 0;
      const latency = cdcData.sync_latency_ms || 0;
      if (queueSize > 1000 || latency > 5000) {
        setSyncStatus('critical');
      } else if (queueSize > 500 || latency > 2000) {
        setSyncStatus('warning');
      } else {
        setSyncStatus('healthy');
      }

    } catch (err) {
      setError(err instanceof Error ? err.message : 'Failed to fetch metrics');
      setSyncStatus('critical');
    } finally {
      setLoading(false);
    }
  }, []);

  const fetchConflictLogs = useCallback(async (page: number) => {
    try {
      const offset = page * PAGE_SIZE;
      const response = await fetch(
        `${API_BASE_URL}/api/conflicts/logs?limit=${PAGE_SIZE}&offset=${offset}`
      );
      if (!response.ok) {
        throw new Error(`HTTP error! status: ${response.status}`);
      }
      const data = await response.json();
      setConflictLogs(data.logs || []);
      setConflictTotal(data.total || 0);
    } catch (err) {
      console.error('Failed to fetch conflict logs:', err);
    }
  }, []);

  useEffect(() => {
    fetchMetrics();
    const interval = setInterval(fetchMetrics, 2000);
    return () => clearInterval(interval);
  }, [fetchMetrics]);

  useEffect(() => {
    if (activeTab === 'conflicts') {
      fetchConflictLogs(conflictPage);
    }
  }, [activeTab, conflictPage, fetchConflictLogs]);

  const formatTime = (isoString: string) => {
    if (!isoString) return 'N/A';
    return new Date(isoString).toLocaleString('zh-CN');
  };

  const getStatusColor = () => {
    switch (syncStatus) {
      case 'healthy': return 'bg-green-500';
      case 'warning': return 'bg-yellow-500';
      case 'critical': return 'bg-red-500';
      default: return 'bg-gray-500';
    }
  };

  const getStatusText = () => {
    switch (syncStatus) {
      case 'healthy': return '正常';
      case 'warning': return '警告';
      case 'critical': return '异常';
      default: return '未知';
    }
  };

  const getWinnerColor = (winner: string) => {
    return winner === 'PG' ? 'text-blue-400' : 'text-purple-400';
  };

  const getWinnerBadge = (winner: string) => {
    return winner === 'PG' 
      ? 'bg-blue-500/20 text-blue-400 border border-blue-500/30' 
      : 'bg-purple-500/20 text-purple-400 border border-purple-500/30';
  };

  const getConflictPieData = () => {
    if (!bidirMetrics?.conflict_stats) return [];
    return [
      { name: 'PG 胜出', value: bidirMetrics.conflict_stats.pg_wins, color: '#3B82F6' },
      { name: 'Neo4j 胜出', value: bidirMetrics.conflict_stats.neo4j_wins, color: '#8B5CF6' },
    ];
  };

  if (loading && !metrics) {
    return (
      <div className="min-h-screen bg-gray-900 text-white flex items-center justify-center">
        <div className="text-xl">加载中...</div>
      </div>
    );
  }

  return (
    <div className="min-h-screen bg-gray-900 text-white p-6">
      <div className="max-w-7xl mx-auto">
        <header className="mb-8">
          <div className="flex items-center justify-between">
            <div>
              <h1 className="text-3xl font-bold text-white">数据同步监控仪表板</h1>
              <p className="text-gray-400 mt-1">PostgreSQL ↔ Neo4j 双向实时同步监控</p>
            </div>
            <div className="flex items-center space-x-4">
              <div className={`px-4 py-2 rounded-full ${getStatusColor()} text-white font-semibold`}>
                {getStatusText()}
              </div>
              {error && (
                <div className="text-red-400 text-sm">
                  {error}
                </div>
              )}
            </div>
          </div>

          <div className="flex space-x-4 mt-6 border-b border-gray-700">
            <button
              onClick={() => setActiveTab('overview')}
              className={`px-6 py-3 font-medium transition-colors ${
                activeTab === 'overview'
                  ? 'text-blue-400 border-b-2 border-blue-400'
                  : 'text-gray-400 hover:text-gray-300'
              }`}
            >
              📊 总览
            </button>
            <button
              onClick={() => setActiveTab('conflicts')}
              className={`px-6 py-3 font-medium transition-colors flex items-center ${
                activeTab === 'conflicts'
                  ? 'text-blue-400 border-b-2 border-blue-400'
                  : 'text-gray-400 hover:text-gray-300'
              }`}
            >
              ⚔️ 冲突解决日志
              {bidirMetrics?.total_conflicts > 0 && (
                <span className="ml-2 px-2 py-0.5 text-xs bg-red-500/20 text-red-400 rounded-full">
                  {bidirMetrics.total_conflicts}
                </span>
              )}
            </button>
          </div>
        </header>

        {activeTab === 'overview' && (
          <>
            <div className="grid grid-cols-1 md:grid-cols-2 lg:grid-cols-3 gap-6 mb-8">
              <MetricCard
                title="PG → Neo4j 同步"
                value={bidirMetrics?.pg_to_neo4j_count?.toLocaleString() || '0'}
                subtitle="PostgreSQL 变更同步到 Neo4j"
                icon="➡️"
              />
              <MetricCard
                title="Neo4j → PG 同步"
                value={bidirMetrics?.neo4j_to_pg_count?.toLocaleString() || '0'}
                subtitle="Neo4j 变更同步到 PostgreSQL"
                icon="⬅️"
              />
              <MetricCard
                title="累计冲突次数"
                value={bidirMetrics?.conflict_stats?.total_conflicts?.toLocaleString() || '0'}
                subtitle="双向同步冲突总数"
                icon="⚔️"
                highlight={bidirMetrics && bidirMetrics.conflict_stats?.total_conflicts > 10}
              />
            </div>

            <div className="grid grid-cols-1 md:grid-cols-2 lg:grid-cols-4 gap-6 mb-8">
              <MetricCard
                title="当前 LSN"
                value={metrics?.last_lsn || 'N/A'}
                subtitle="最后处理的日志序列号"
                icon="📊"
              />
              <MetricCard
                title="已处理记录"
                value={metrics?.processed_count?.toLocaleString() || '0'}
                subtitle="总计处理数量"
                icon="✅"
              />
              <MetricCard
                title="队列积压"
                value={metrics?.queue_size?.toLocaleString() || '0'}
                subtitle="待处理事件数"
                icon="📦"
                highlight={metrics && metrics.queue_size > 500}
              />
              <MetricCard
                title="同步延迟"
                value={`${metrics?.sync_latency_ms || 0} ms`}
                subtitle="平均写入延迟"
                icon="⏱️"
                highlight={metrics && metrics.sync_latency_ms > 2000}
              />
            </div>

            <div className="grid grid-cols-1 lg:grid-cols-3 gap-6 mb-8">
              <div className="lg:col-span-2 bg-gray-800 rounded-xl p-6">
                <h2 className="text-xl font-semibold mb-4">同步延迟趋势 (ms)</h2>
                <div className="h-64">
                  <ResponsiveContainer width="100%" height="100%">
                    <AreaChart data={history}>
                      <CartesianGrid strokeDasharray="3 3" stroke="#374151" />
                      <XAxis dataKey="time" stroke="#9CA3AF" fontSize={12} />
                      <YAxis stroke="#9CA3AF" fontSize={12} />
                      <Tooltip
                        contentStyle={{ backgroundColor: '#1F2937', border: 'none', borderRadius: '8px' }}
                        labelStyle={{ color: '#9CA3AF' }}
                      />
                      <Area
                        type="monotone"
                        dataKey="latency"
                        stroke="#60A5FA"
                        fill="#3B82F6"
                        fillOpacity={0.3}
                        name="延迟 (ms)"
                      />
                    </AreaChart>
                  </ResponsiveContainer>
                </div>
              </div>

              <div className="bg-gray-800 rounded-xl p-6">
                <h2 className="text-xl font-semibold mb-4">冲突解决统计</h2>
                <div className="h-48">
                  <ResponsiveContainer width="100%" height="100%">
                    <PieChart>
                      <Pie
                        data={getConflictPieData()}
                        cx="50%"
                        cy="50%"
                        innerRadius={40}
                        outerRadius={70}
                        dataKey="value"
                        label={({ name, percent }) => `${name} ${(percent * 100).toFixed(0)}%`}
                        labelLine={false}
                      >
                        {getConflictPieData().map((entry, index) => (
                          <Cell key={`cell-${index}`} fill={entry.color} />
                        ))}
                      </Pie>
                      <Tooltip
                        contentStyle={{ backgroundColor: '#1F2937', border: 'none', borderRadius: '8px' }}
                        labelStyle={{ color: '#9CA3AF' }}
                      />
                    </PieChart>
                  </ResponsiveContainer>
                </div>
                <div className="mt-4 space-y-2">
                  <div className="flex justify-between text-sm">
                    <span className="text-gray-400">24 小时内冲突:</span>
                    <span className="text-yellow-400 font-medium">
                      {bidirMetrics?.conflict_stats?.last_24h || 0}
                    </span>
                  </div>
                  <div className="flex justify-between text-sm">
                    <span className="text-gray-400">PG 胜出:</span>
                    <span className="text-blue-400 font-medium">
                      {bidirMetrics?.conflict_stats?.pg_wins || 0}
                    </span>
                  </div>
                  <div className="flex justify-between text-sm">
                    <span className="text-gray-400">Neo4j 胜出:</span>
                    <span className="text-purple-400 font-medium">
                      {bidirMetrics?.conflict_stats?.neo4j_wins || 0}
                    </span>
                  </div>
                </div>
              </div>
            </div>

            <div className="grid grid-cols-1 lg:grid-cols-2 gap-6 mb-8">
              <div className="bg-gray-800 rounded-xl p-6">
                <h2 className="text-xl font-semibold mb-4">队列积压趋势</h2>
                <div className="h-64">
                  <ResponsiveContainer width="100%" height="100%">
                    <LineChart data={history}>
                      <CartesianGrid strokeDasharray="3 3" stroke="#374151" />
                      <XAxis dataKey="time" stroke="#9CA3AF" fontSize={12} />
                      <YAxis stroke="#9CA3AF" fontSize={12} />
                      <Tooltip
                        contentStyle={{ backgroundColor: '#1F2937', border: 'none', borderRadius: '8px' }}
                        labelStyle={{ color: '#9CA3AF' }}
                      />
                      <Line
                        type="monotone"
                        dataKey="queueSize"
                        stroke="#F59E0B"
                        strokeWidth={2}
                        dot={false}
                        name="队列大小"
                      />
                    </LineChart>
                  </ResponsiveContainer>
                </div>
              </div>

              <div className="bg-gray-800 rounded-xl p-6">
                <h2 className="text-xl font-semibold mb-4">详细信息</h2>
                <div className="space-y-4">
                  <DetailRow label="最后处理时间" value={formatTime(metrics?.last_processed_at || '')} />
                  <DetailRow label="错误计数" value={metrics?.errors_count?.toLocaleString() || '0'} highlight={metrics && metrics.errors_count > 0} />
                  <DetailRow label="上次冲突时间" value={formatTime(bidirMetrics?.last_conflict_time || '')} highlight={!!bidirMetrics?.last_conflict_time} />
                  <DetailRow label="同步模式" value="双向同步 (LWW 策略)" />
                  <DetailRow label="冲突解决策略" value="最后写入时间戳 (LWW)" />
                  <DetailRow label="同步状态" value={getStatusText()} />
                </div>
              </div>
            </div>

            <div className="grid grid-cols-1 lg:grid-cols-2 gap-6">
              <div className="bg-gray-800 rounded-xl p-6">
                <h2 className="text-xl font-semibold mb-4">快捷操作</h2>
                <div className="space-y-3">
                  <button
                    onClick={fetchMetrics}
                    className="w-full bg-blue-600 hover:bg-blue-700 text-white py-3 px-4 rounded-lg transition-colors font-medium"
                  >
                    🔄 刷新数据
                  </button>
                  <button
                    onClick={async () => {
                      try {
                        await fetch(`${API_BASE_URL}/api/sync/full`, { method: 'POST' });
                        alert('全量同步已启动');
                      } catch (err) {
                        alert('启动失败');
                      }
                    }}
                    className="w-full bg-purple-600 hover:bg-purple-700 text-white py-3 px-4 rounded-lg transition-colors font-medium"
                  >
                    📥 全量同步
                  </button>
                  <button
                    onClick={async () => {
                      if (confirm('确定要重置检查点吗？这将从头开始同步。')) {
                        try {
                          await fetch(`${API_BASE_URL}/api/checkpoint/reset`, { method: 'POST' });
                          alert('检查点已重置');
                        } catch (err) {
                          alert('重置失败');
                        }
                      }
                    }}
                    className="w-full bg-red-600 hover:bg-red-700 text-white py-3 px-4 rounded-lg transition-colors font-medium"
                  >
                    🔁 重置检查点
                  </button>
                </div>
              </div>

              <div className="bg-gray-800 rounded-xl p-6">
                <h2 className="text-xl font-semibold mb-4">最近冲突</h2>
                {conflictLogs.length === 0 ? (
                  <div className="text-gray-400 text-center py-8">
                    暂无冲突记录
                  </div>
                ) : (
                  <div className="space-y-3 max-h-64 overflow-y-auto">
                    {conflictLogs.slice(0, 5).map((log) => (
                      <div key={log.id} className="bg-gray-700/50 rounded-lg p-3">
                        <div className="flex justify-between items-start mb-2">
                          <span className="text-sm text-gray-400">
                            {log.table_name} #{log.record_id}
                          </span>
                          <span className={`px-2 py-0.5 text-xs rounded-full ${getWinnerBadge(log.winner_source)}`}>
                            {log.winner_source} 胜出
                          </span>
                        </div>
                        <div className="text-xs text-gray-500">
                          {formatTime(log.resolved_at)}
                        </div>
                      </div>
                    ))}
                  </div>
                )}
                {conflictLogs.length > 0 && (
                  <button
                    onClick={() => setActiveTab('conflicts')}
                    className="w-full mt-4 text-blue-400 hover:text-blue-300 text-sm font-medium"
                  >
                    查看全部冲突日志 →
                  </button>
                )}
              </div>
            </div>
          </>
        )}

        {activeTab === 'conflicts' && (
          <div className="bg-gray-800 rounded-xl p-6">
            <div className="flex justify-between items-center mb-6">
              <h2 className="text-xl font-semibold">冲突解决日志</h2>
              <div className="flex items-center space-x-4">
                <span className="text-gray-400 text-sm">
                  共 {conflictTotal} 条记录
                </span>
                <button
                  onClick={() => fetchConflictLogs(conflictPage)}
                  className="px-4 py-2 bg-blue-600 hover:bg-blue-700 rounded-lg text-sm font-medium transition-colors"
                >
                  🔄 刷新
                </button>
              </div>
            </div>

            <div className="bg-gray-700/30 rounded-lg p-4 mb-6 border border-gray-600">
              <h3 className="font-medium text-blue-400 mb-2">⚔️ 冲突解决策略说明</h3>
              <p className="text-sm text-gray-300">
                系统采用 <strong>最后写入时间戳 (LWW - Last Write Wins)</strong> 策略解决双向同步冲突。
                当同一记录在 PG 和 Neo4j 中被同时修改时，<code className="bg-gray-700 px-1 rounded">last_modified_at</code> 时间戳更新的一方胜出。
                如果时间戳相同，则比较 <code className="bg-gray-700 px-1 rounded">sync_version</code> 版本号。
              </p>
            </div>

            {conflictLogs.length === 0 ? (
              <div className="text-gray-400 text-center py-16">
                <div className="text-5xl mb-4">🎉</div>
                <div className="text-xl">暂无冲突记录</div>
                <div className="text-sm mt-2">双向同步运行正常，未检测到冲突</div>
              </div>
            ) : (
              <>
                <div className="overflow-x-auto">
                  <table className="w-full">
                    <thead>
                      <tr className="border-b border-gray-700">
                        <th className="text-left py-3 px-4 text-gray-400 font-medium text-sm">ID</th>
                        <th className="text-left py-3 px-4 text-gray-400 font-medium text-sm">表名</th>
                        <th className="text-left py-3 px-4 text-gray-400 font-medium text-sm">记录ID</th>
                        <th className="text-left py-3 px-4 text-gray-400 font-medium text-sm">PG 值</th>
                        <th className="text-left py-3 px-4 text-gray-400 font-medium text-sm">Neo4j 值</th>
                        <th className="text-left py-3 px-4 text-gray-400 font-medium text-sm">PG 时间</th>
                        <th className="text-left py-3 px-4 text-gray-400 font-medium text-sm">Neo4j 时间</th>
                        <th className="text-left py-3 px-4 text-gray-400 font-medium text-sm">胜出方</th>
                        <th className="text-left py-3 px-4 text-gray-400 font-medium text-sm">解决时间</th>
                      </tr>
                    </thead>
                    <tbody>
                      {conflictLogs.map((log) => (
                        <tr key={log.id} className="border-b border-gray-700/50 hover:bg-gray-700/30 transition-colors">
                          <td className="py-3 px-4 text-sm text-gray-400">{log.id}</td>
                          <td className="py-3 px-4 text-sm">
                            <code className="bg-gray-700 px-2 py-0.5 rounded text-xs">{log.table_name}</code>
                          </td>
                          <td className="py-3 px-4 text-sm font-mono">{log.record_id}</td>
                          <td className="py-3 px-4 text-sm max-w-xs truncate" title={log.pg_value}>
                            <span className="text-blue-400">{log.pg_value?.substring(0, 50) || '-'}{log.pg_value?.length > 50 ? '...' : ''}</span>
                          </td>
                          <td className="py-3 px-4 text-sm max-w-xs truncate" title={log.neo4j_value}>
                            <span className="text-purple-400">{log.neo4j_value?.substring(0, 50) || '-'}{log.neo4j_value?.length > 50 ? '...' : ''}</span>
                          </td>
                          <td className="py-3 px-4 text-xs text-gray-400">
                            {log.pg_timestamp ? new Date(log.pg_timestamp).toLocaleString('zh-CN', { hour12: false }) : '-'}
                          </td>
                          <td className="py-3 px-4 text-xs text-gray-400">
                            {log.neo4j_timestamp ? new Date(log.neo4j_timestamp).toLocaleString('zh-CN', { hour12: false }) : '-'}
                          </td>
                          <td className="py-3 px-4">
                            <span className={`px-2 py-1 text-xs rounded-full font-medium ${getWinnerBadge(log.winner_source)}`}>
                              {log.winner_source}
                            </span>
                          </td>
                          <td className="py-3 px-4 text-xs text-gray-400">
                            {log.resolved_at ? new Date(log.resolved_at).toLocaleString('zh-CN', { hour12: false }) : '-'}
                          </td>
                        </tr>
                      ))}
                    </tbody>
                  </table>
                </div>

                <div className="flex justify-between items-center mt-6">
                  <div className="text-sm text-gray-400">
                    显示 {(conflictPage * PAGE_SIZE) + 1} - {Math.min((conflictPage + 1) * PAGE_SIZE, conflictTotal)} 条，共 {conflictTotal} 条
                  </div>
                  <div className="flex space-x-2">
                    <button
                      onClick={() => setConflictPage(Math.max(0, conflictPage - 1))}
                      disabled={conflictPage === 0}
                      className="px-4 py-2 bg-gray-700 hover:bg-gray-600 disabled:opacity-50 disabled:cursor-not-allowed rounded-lg text-sm font-medium transition-colors"
                    >
                      ← 上一页
                    </button>
                    <button
                      onClick={() => setConflictPage(conflictPage + 1)}
                      disabled={(conflictPage + 1) * PAGE_SIZE >= conflictTotal}
                      className="px-4 py-2 bg-gray-700 hover:bg-gray-600 disabled:opacity-50 disabled:cursor-not-allowed rounded-lg text-sm font-medium transition-colors"
                    >
                      下一页 →
                    </button>
                  </div>
                </div>
              </>
            )}
          </div>
        )}

        <footer className="mt-8 text-center text-gray-500 text-sm">
          数据每 2 秒自动刷新 | 数据同步服务 v2.0 | 双向同步 + LWW 冲突解决
        </footer>
      </div>
    </div>
  );
};

interface MetricCardProps {
  title: string;
  value: string;
  subtitle: string;
  icon: string;
  highlight?: boolean;
}

const MetricCard: React.FC<MetricCardProps> = ({ title, value, subtitle, icon, highlight }) => (
  <div className={`bg-gray-800 rounded-xl p-6 ${highlight ? 'border-2 border-yellow-500' : ''}`}>
    <div className="flex items-start justify-between">
      <div>
        <p className="text-gray-400 text-sm">{title}</p>
        <p className={`text-2xl font-bold mt-1 ${highlight ? 'text-yellow-400' : 'text-white'}`}>
          {value}
        </p>
        <p className="text-gray-500 text-xs mt-1">{subtitle}</p>
      </div>
      <div className="text-3xl">{icon}</div>
    </div>
  </div>
);

interface DetailRowProps {
  label: string;
  value: string;
  highlight?: boolean;
}

const DetailRow: React.FC<DetailRowProps> = ({ label, value, highlight }) => (
  <div className="flex justify-between items-center py-2 border-b border-gray-700">
    <span className="text-gray-400">{label}</span>
    <span className={`font-medium ${highlight ? 'text-yellow-400' : 'text-white'}`}>
      {value}
    </span>
  </div>
);

export default Dashboard;
