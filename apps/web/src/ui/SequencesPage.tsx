import { useState, type FormEvent } from 'react';
import { useQuery, useQueryClient } from '@tanstack/react-query';
import { apiFetch } from '../api-client.js';

const API_URL = import.meta.env.VITE_API_URL ?? '';

type Group = { id: string; gatewayGroupId: string | null; status: string };
type Sequence = { id: string; name: string; stepCount: number };
type Preflight = {
  steps: Array<{
    index: number;
    accountRole: 'admin' | 'member';
    text: string;
    delaySeconds: number;
    resolvedVars: Record<string, string>;
    varSources: Record<string, string>;
  }>;
};
type Run = {
  id: string;
  groupId: string;
  status: 'running' | 'finished' | 'failed' | 'stopped';
  currentStepIndex: number;
  steps: Array<{
    index: number;
    status: string;
    scheduledAt: string;
    sentAt: string | null;
    clientMsgId: string | null;
    resolvedVars: Record<string, string>;
    varSources: Record<string, string>;
    errorCode: string | null;
  }>;
};

const sampleDefinition = JSON.stringify(
  {
    name: '活动提醒',
    steps: [
      {
        index: 1,
        accountRole: 'admin',
        text: '{event} 将于 {time} 开始，请提前准备',
        delaySeconds: 10,
      },
      {
        index: 2,
        accountRole: 'member',
        text: '提醒：{event} 的资料已上传到 {location}',
        delaySeconds: 5,
      },
    ],
  },
  null,
  2,
);

export function SequencesPage({ accessToken, canEdit }: { accessToken: string; canEdit: boolean }) {
  const queryClient = useQueryClient();
  const [definitionText, setDefinitionText] = useState(sampleDefinition);
  const [groupId, setGroupId] = useState('');
  const [sequenceId, setSequenceId] = useState('');
  const [varsText, setVarsText] = useState(
    JSON.stringify({ event: '团队分享会', time: '15:00', location: '共享盘' }, null, 2),
  );
  const [stepVarsText, setStepVarsText] = useState('{}');
  const [preflight, setPreflight] = useState<Preflight | null>(null);
  const [runId, setRunId] = useState<string | null>(null);
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState('');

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
  const sequencesQuery = useQuery({
    queryKey: ['sequences'],
    queryFn: async () => {
      const response = await apiFetch(`${API_URL}/api/sequences`, {
        headers: { authorization: `Bearer ${accessToken}` },
      });
      if (!response.ok) throw new Error('序列列表加载失败');
      return (await response.json()) as Sequence[];
    },
  });
  const runQuery = useQuery({
    queryKey: ['sequence-run', runId],
    enabled: Boolean(runId),
    queryFn: async () => {
      const response = await apiFetch(`${API_URL}/api/sequence-runs/${runId}`, {
        headers: { authorization: `Bearer ${accessToken}` },
      });
      if (!response.ok) throw new Error('运行进度加载失败');
      return (await response.json()) as Run;
    },
    refetchInterval: (query) => (query.state.data?.status === 'running' ? 1_000 : false),
  });

  async function createSequence(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    setBusy(true);
    setError('');
    try {
      const definition = parseJson(definitionText, '序列定义');
      const response = await apiFetch(`${API_URL}/api/sequences`, {
        method: 'POST',
        headers: {
          authorization: `Bearer ${accessToken}`,
          'content-type': 'application/json',
        },
        body: JSON.stringify(definition),
      });
      if (!response.ok) throw await responseError(response, '创建序列失败');
      setDefinitionText(sampleDefinition);
      await queryClient.invalidateQueries({ queryKey: ['sequences'] });
    } catch (cause) {
      setError(cause instanceof Error ? cause.message : '创建序列失败');
    } finally {
      setBusy(false);
    }
  }

  async function requestPreflight() {
    setBusy(true);
    setError('');
    try {
      const input = runInput();
      const response = await apiFetch(`${API_URL}/api/groups/${groupId}/sequence-runs/preflight`, {
        method: 'POST',
        headers: {
          authorization: `Bearer ${accessToken}`,
          'content-type': 'application/json',
        },
        body: JSON.stringify(input),
      });
      if (!response.ok) throw await responseError(response, '预检失败');
      setPreflight((await response.json()) as Preflight);
    } catch (cause) {
      setError(cause instanceof Error ? cause.message : '预检失败');
      setPreflight(null);
    } finally {
      setBusy(false);
    }
  }

  async function startRun() {
    setBusy(true);
    setError('');
    try {
      const response = await apiFetch(`${API_URL}/api/groups/${groupId}/sequence-runs`, {
        method: 'POST',
        headers: {
          authorization: `Bearer ${accessToken}`,
          'content-type': 'application/json',
        },
        body: JSON.stringify(runInput()),
      });
      if (!response.ok) throw await responseError(response, '启动序列失败');
      const result = (await response.json()) as { runId: string };
      setRunId(result.runId);
      setPreflight(null);
      await queryClient.invalidateQueries({ queryKey: ['groups'] });
    } catch (cause) {
      setError(cause instanceof Error ? cause.message : '启动序列失败');
      setPreflight(null);
    } finally {
      setBusy(false);
    }
  }

  function runInput() {
    return {
      sequenceId,
      vars: parseJson(varsText, 'vars'),
      stepVars: parseJson(stepVarsText, 'stepVars'),
    };
  }

  return (
    <section className="page-content">
      <div className="page-heading">
        <div>
          <div className="eyebrow muted">SCHEDULED MESSAGING</div>
          <h1>消息序列</h1>
          <p>先预检每一步的变量取值与来源，再按网关确认时间逐步排期发送。</p>
        </div>
        <button
          className="secondary-button"
          onClick={() => void Promise.all([sequencesQuery.refetch(), groupsQuery.refetch()])}
        >
          ↻ 刷新
        </button>
      </div>

      <div className="sequence-page-grid">
        {canEdit && (
          <section className="sequence-card">
            <div className="section-heading">
              <div>
                <h2>新建序列</h2>
                <p>使用 JSON 定义步骤、发送角色和间隔秒数。</p>
              </div>
            </div>
            <form onSubmit={(event) => void createSequence(event)}>
              <label className="sequence-field">
                序列 JSON
                <textarea
                  className="sequence-json"
                  value={definitionText}
                  onChange={(event) => setDefinitionText(event.target.value)}
                />
              </label>
              <button className="primary-button" disabled={busy} type="submit">
                保存序列
              </button>
            </form>
          </section>
        )}

        <section className="sequence-card">
          <div className="section-heading">
            <div>
              <h2>运行序列</h2>
              <p>同一个群同一时间只允许一个序列运行。</p>
            </div>
            <span className="table-count">{sequencesQuery.data?.length ?? 0} SEQUENCES</span>
          </div>
          <div className="sequence-form-grid">
            <label className="sequence-field">
              群组
              <select value={groupId} onChange={(event) => setGroupId(event.target.value)}>
                <option value="">选择群组</option>
                {groupsQuery.data
                  ?.filter((group) => group.status === 'active')
                  .map((group) => (
                    <option key={group.id} value={group.id}>
                      {group.gatewayGroupId ?? group.id}
                    </option>
                  ))}
              </select>
            </label>
            <label className="sequence-field">
              序列
              <select value={sequenceId} onChange={(event) => setSequenceId(event.target.value)}>
                <option value="">选择序列</option>
                {sequencesQuery.data?.map((sequence) => (
                  <option key={sequence.id} value={sequence.id}>
                    {sequence.name} · {sequence.stepCount} 步
                  </option>
                ))}
              </select>
            </label>
            <label className="sequence-field">
              vars
              <textarea
                className="sequence-json small-json"
                value={varsText}
                onChange={(event) => setVarsText(event.target.value)}
              />
            </label>
            <label className="sequence-field">
              stepVars
              <textarea
                className="sequence-json small-json"
                value={stepVarsText}
                onChange={(event) => setStepVarsText(event.target.value)}
              />
            </label>
          </div>
          {canEdit && (
            <button
              className="primary-button"
              disabled={busy || !groupId || !sequenceId}
              onClick={() => void requestPreflight()}
            >
              {busy ? '正在预检…' : '预检并查看计划'}
            </button>
          )}
        </section>
      </div>

      {error && <div className="notice-error">{error}</div>}
      {sequencesQuery.isError && <div className="notice-error">{sequencesQuery.error.message}</div>}

      {runQuery.data && (
        <section className="sequence-card sequence-run-card">
          <div className="section-heading">
            <div>
              <h2>运行进度</h2>
              <p>
                当前步骤 {runQuery.data.currentStepIndex} / {runQuery.data.steps.length}
              </p>
            </div>
            <span
              className={`status-pill status-${runQuery.data.status === 'running' ? 'online' : runQuery.data.status === 'failed' ? 'suspended' : 'disconnected'}`}
            >
              <i />
              {runStatusLabel(runQuery.data.status)}
            </span>
          </div>
          <div className="sequence-step-list">
            {runQuery.data.steps.map((step) => (
              <article className="sequence-step-row" key={step.index}>
                <strong>步骤 {step.index}</strong>
                <span>{stepStatusLabel(step.status)}</span>
                <time>{new Date(step.scheduledAt).toLocaleTimeString()}</time>
                <small>
                  {step.sentAt
                    ? `已发出 ${new Date(step.sentAt).toLocaleTimeString()}`
                    : (step.errorCode ?? '等待中')}
                </small>
              </article>
            ))}
          </div>
        </section>
      )}

      {preflight && (
        <div className="dialog-backdrop" role="presentation">
          <section
            className="dialog-card"
            role="dialog"
            aria-modal="true"
            aria-labelledby="sequence-preview-title"
          >
            <div className="section-heading">
              <div>
                <h2 id="sequence-preview-title">启动前预检</h2>
                <p>确认每一步的最终变量值和来源。</p>
              </div>
              <button className="icon-button" aria-label="关闭" onClick={() => setPreflight(null)}>
                ×
              </button>
            </div>
            <div className="sequence-step-list">
              {preflight.steps.map((step) => (
                <article className="sequence-step-row preview-step" key={step.index}>
                  <strong>
                    步骤 {step.index} · {step.accountRole === 'admin' ? '管理员账号' : '普通成员'}
                  </strong>
                  <p>{step.text}</p>
                  <small>
                    间隔 {step.delaySeconds}s ·{' '}
                    {Object.entries(step.resolvedVars)
                      .map(([key, value]) => `${key}=${value} (${step.varSources[key]})`)
                      .join('，') || '无变量'}
                  </small>
                </article>
              ))}
            </div>
            <div className="dialog-actions">
              <button className="secondary-button" onClick={() => setPreflight(null)}>
                返回修改
              </button>
              <button className="primary-button" disabled={busy} onClick={() => void startRun()}>
                确认启动
              </button>
            </div>
          </section>
        </div>
      )}
    </section>
  );
}

function parseJson(text: string, field: string): Record<string, unknown> {
  try {
    const parsed = JSON.parse(text) as unknown;
    if (typeof parsed !== 'object' || parsed === null || Array.isArray(parsed)) throw new Error();
    return parsed as Record<string, unknown>;
  } catch {
    throw new Error(`${field} 必须是 JSON 对象`);
  }
}

async function responseError(response: Response, fallback: string): Promise<Error> {
  const payload = (await response.json().catch(() => null)) as {
    error?: {
      code?: string;
      message?: string;
      stepIndex?: number;
      key?: string;
      details?: { stepIndex?: number; key?: string };
    };
  } | null;
  const issue = payload?.error;
  const stepIndex = issue?.stepIndex ?? issue?.details?.stepIndex;
  const key = issue?.key ?? issue?.details?.key;
  const detail = stepIndex ? `（步骤 ${stepIndex}，变量 ${key ?? ''}）` : '';
  return new Error(
    `${payload?.error?.message ?? fallback}${detail} [${payload?.error?.code ?? response.status}]`,
  );
}

function runStatusLabel(status: Run['status']): string {
  return { running: '运行中', finished: '已完成', failed: '失败', stopped: '已停止' }[status];
}

function stepStatusLabel(status: string): string {
  return (
    { pending: '待发送', accepted: '已入队', sent: '已发送', skipped: '已跳过', failed: '失败' }[
      status
    ] ?? status
  );
}
