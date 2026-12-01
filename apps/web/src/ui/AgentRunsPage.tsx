import { useState } from 'react';
import { useQuery } from '@tanstack/react-query';
import { apiFetch } from '../api-client.js';

const API_URL = import.meta.env.VITE_API_URL ?? '';

type Group = { id: string; gatewayGroupId: string | null; status: string };
type AgentRunSummary = {
  id: string;
  runId: string;
  status: 'running' | 'finished' | 'failed' | 'blocked' | 'cancelled';
  finishReason: string | null;
  summary: string | null;
  stepCount: number;
  startedAt: string;
  finishedAt: string | null;
};
type AgentRun = AgentRunSummary & {
  groupId: string;
  triggerMessageIds: string[];
  activeMs: number;
  protocolErrorCount: number;
  steps: Array<{
    id: string;
    turnNo: number;
    type: 'tool_use' | 'final' | 'protocol_error';
    toolName: string | null;
    input: unknown;
    result: unknown;
    resultSummary: string;
    auditDecision: string | null;
    errorCode: string | null;
    isError: boolean;
    truncated: boolean;
    rawResponse: string | null;
    createdAt: string;
  }>;
};

export function AgentRunsPage({ accessToken }: { accessToken: string }) {
  const [selectedGroupId, setSelectedGroupId] = useState('');
  const [selectedRunId, setSelectedRunId] = useState('');
  const groupsQuery = useQuery({
    queryKey: ['groups'],
    queryFn: async () => {
      const response = await apiFetch(`${API_URL}/api/groups`, {
        headers: { authorization: `Bearer ${accessToken}` },
      });
      if (!response.ok) throw new Error('群组列表加载失败');
      return (await response.json()) as Group[];
    },
  });
  const groupId = selectedGroupId || groupsQuery.data?.[0]?.id || '';
  const runsQuery = useQuery({
    queryKey: ['agent-runs', groupId],
    enabled: Boolean(groupId),
    queryFn: async () => {
      const response = await apiFetch(`${API_URL}/api/groups/${groupId}/agent-runs`, {
        headers: { authorization: `Bearer ${accessToken}` },
      });
      if (!response.ok) throw new Error('Agent 运行列表加载失败');
      return (await response.json()) as AgentRunSummary[];
    },
    refetchInterval: (query) =>
      query.state.data?.some((run) => run.status === 'running') ? 1_500 : false,
  });
  const activeRunId =
    runsQuery.data?.find((run) => run.id === selectedRunId)?.id ?? runsQuery.data?.[0]?.id ?? '';
  const detailQuery = useQuery({
    queryKey: ['agent-run', activeRunId],
    enabled: Boolean(activeRunId),
    queryFn: async () => {
      const response = await apiFetch(`${API_URL}/api/agent-runs/${activeRunId}`, {
        headers: { authorization: `Bearer ${accessToken}` },
      });
      if (!response.ok) throw new Error('Agent 运行详情加载失败');
      return (await response.json()) as AgentRun;
    },
    refetchInterval: (query) => (query.state.data?.status === 'running' ? 1_500 : false),
  });

  return (
    <section className="page-content">
      <div className="page-heading">
        <div>
          <div className="eyebrow muted">AGENT AUDIT TRAIL</div>
          <h1>Agent 运行</h1>
          <p>查看每次运行的结论、工具调用、审计结果和协议错误。</p>
        </div>
        <button
          className="secondary-button"
          onClick={() =>
            void Promise.all([groupsQuery.refetch(), runsQuery.refetch(), detailQuery.refetch()])
          }
        >
          ↻ 刷新
        </button>
      </div>

      <section className="sequence-card agent-toolbar">
        <label className="sequence-field">
          群组
          <select
            value={groupId}
            onChange={(event) => {
              setSelectedGroupId(event.target.value);
              setSelectedRunId('');
            }}
          >
            <option value="">选择群组</option>
            {groupsQuery.data?.map((group) => (
              <option key={group.id} value={group.id}>
                {group.gatewayGroupId ?? group.id} · {group.status}
              </option>
            ))}
          </select>
        </label>
        {groupId && runsQuery.data && (
          <span className="table-count">{runsQuery.data.length} RUNS</span>
        )}
      </section>

      {groupsQuery.isError && <div className="notice-error">{groupsQuery.error.message}</div>}
      {runsQuery.isError && <div className="notice-error">{runsQuery.error.message}</div>}

      <div className="agent-layout">
        <section className="sequence-card agent-run-list">
          <div className="section-heading">
            <div>
              <h2>运行记录</h2>
              <p>按最近开始时间排序</p>
            </div>
          </div>
          {runsQuery.isLoading ? (
            <div className="empty-state">正在加载运行记录…</div>
          ) : runsQuery.data?.length ? (
            <div className="agent-run-items">
              {runsQuery.data.map((run) => (
                <button
                  className={`agent-run-item ${activeRunId === run.id ? 'selected' : ''}`}
                  key={run.id}
                  onClick={() => setSelectedRunId(run.id)}
                >
                  <span className={`status-pill status-${runStatusClass(run.status)}`}>
                    <i />
                    {runStatusLabel(run.status)}
                  </span>
                  <strong>{run.summary || finishReasonLabel(run.finishReason)}</strong>
                  <small>
                    {new Date(run.startedAt).toLocaleString()} · {run.stepCount} 步
                  </small>
                </button>
              ))}
            </div>
          ) : (
            <div className="empty-state">该群组还没有 Agent 运行记录。</div>
          )}
        </section>

        <section className="sequence-card agent-detail">
          {detailQuery.isLoading ? (
            <div className="empty-state">正在加载运行详情…</div>
          ) : detailQuery.isError ? (
            <div className="notice-error">{detailQuery.error.message}</div>
          ) : detailQuery.data ? (
            <>
              <div className="section-heading">
                <div>
                  <h2>运行详情</h2>
                  <p className="agent-run-id">{detailQuery.data.runId}</p>
                </div>
                <span className={`status-pill status-${runStatusClass(detailQuery.data.status)}`}>
                  <i />
                  {runStatusLabel(detailQuery.data.status)}
                </span>
              </div>
              <div className="agent-metrics">
                <div>
                  <small>执行步数</small>
                  <strong>{detailQuery.data.stepCount}</strong>
                </div>
                <div>
                  <small>活跃时间</small>
                  <strong>{formatDuration(detailQuery.data.activeMs)}</strong>
                </div>
                <div>
                  <small>协议错误</small>
                  <strong>{detailQuery.data.protocolErrorCount}</strong>
                </div>
                <div>
                  <small>结束原因</small>
                  <strong>{finishReasonLabel(detailQuery.data.finishReason)}</strong>
                </div>
              </div>
              {detailQuery.data.summary && (
                <p className="agent-summary">{detailQuery.data.summary}</p>
              )}
              <div className="agent-steps">
                {detailQuery.data.steps.map((step) => (
                  <article
                    className={`agent-step ${step.isError ? 'agent-step-error' : ''}`}
                    key={step.id}
                  >
                    <div className="agent-step-heading">
                      <strong>
                        第 {step.turnNo} 步 · {stepTypeLabel(step.type, step.toolName)}
                      </strong>
                      <time>{new Date(step.createdAt).toLocaleTimeString()}</time>
                    </div>
                    {step.auditDecision && (
                      <span className="audit-badge">审计：{step.auditDecision}</span>
                    )}
                    {step.errorCode && <span className="agent-error-code">{step.errorCode}</span>}
                    {step.type === 'tool_use' && <JsonBlock label="工具输入" value={step.input} />}
                    {step.result !== null && <JsonBlock label="结果" value={step.result} />}
                    {step.rawResponse && (
                      <details className="raw-response">
                        <summary>查看原始响应{step.truncated ? '（已截断）' : ''}</summary>
                        <pre>{step.rawResponse}</pre>
                      </details>
                    )}
                  </article>
                ))}
              </div>
            </>
          ) : (
            <div className="empty-state">选择一条运行记录查看详情。</div>
          )}
        </section>
      </div>
    </section>
  );
}

function JsonBlock({ label, value }: { label: string; value: unknown }) {
  return (
    <details className="agent-json-block">
      <summary>{label}</summary>
      <pre>{formatJson(value)}</pre>
    </details>
  );
}

function formatJson(value: unknown): string {
  try {
    return JSON.stringify(value, null, 2) ?? String(value);
  } catch {
    return String(value);
  }
}

function formatDuration(activeMs: number): string {
  if (activeMs < 1_000) return `${activeMs} ms`;
  return `${(activeMs / 1_000).toFixed(1)} s`;
}

function runStatusClass(status: AgentRunSummary['status']): string {
  if (status === 'running' || status === 'finished') return 'online';
  if (status === 'blocked') return 'rate_limited';
  return 'suspended';
}

function runStatusLabel(status: AgentRunSummary['status']): string {
  const labels: Record<AgentRunSummary['status'], string> = {
    running: '运行中',
    finished: '已完成',
    failed: '失败',
    blocked: '已阻止',
    cancelled: '已取消',
  };
  return labels[status];
}

function finishReasonLabel(reason: string | null): string {
  if (!reason) return '—';
  const labels: Record<string, string> = {
    final: '正常结束',
    budget_exhausted: '达到运行上限',
    audit_blocked: '审计阻止',
    cancelled: '已取消',
    protocol_errors: '协议错误',
  };
  return labels[reason] ?? reason;
}

function stepTypeLabel(type: AgentRun['steps'][number]['type'], toolName: string | null): string {
  if (type === 'tool_use') return `调用工具 · ${toolName ?? 'unknown'}`;
  if (type === 'final') return 'Agent 回复';
  return '协议错误';
}
