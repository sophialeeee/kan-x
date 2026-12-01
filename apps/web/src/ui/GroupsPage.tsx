import { useState, type FormEvent } from 'react';
import { useQuery, useQueryClient } from '@tanstack/react-query';
import { apiFetch } from '../api-client.js';

type Account = {
  id: string;
  status: 'idle' | 'online' | 'rate_limited' | 'disconnected' | 'suspended' | 'session_expired';
};
type Group = {
  id: string;
  gatewayGroupId: string | null;
  status: 'active' | 'unreachable' | 'left';
  creatorAccountId: string | null;
  agentEnabled: boolean;
  autoKickEnabled: boolean;
  members: Array<{ accountId: string | null; platformUserId: string; role: string }>;
};
type Message = {
  msgId: string | null;
  clientMsgId: string | null;
  senderPlatformUserId: string | null;
  isOwn: boolean;
  text: string;
  sentAt: string;
  deliveryStatus: string;
  failCode: string | null;
  mediaDownloadStatus: string;
  mediaUrl: string | null;
};
type AgentRunSummary = {
  id: string;
  status: 'running' | 'finished' | 'failed' | 'blocked' | 'cancelled';
  finishReason: string | null;
  summary: string | null;
  stepCount: number;
  startedAt: string;
};

const API_URL = import.meta.env.VITE_API_URL ?? '';

export function GroupsPage({
  accessToken,
  accounts,
  canEdit,
}: {
  accessToken: string;
  accounts: Account[];
  canEdit: boolean;
}) {
  const queryClient = useQueryClient();
  const [creatorAccountId, setCreatorAccountId] = useState('');
  const [memberAccountIds, setMemberAccountIds] = useState<string[]>([]);
  const [busy, setBusy] = useState(false);
  const [leavingGroupId, setLeavingGroupId] = useState<string | null>(null);
  const [error, setError] = useState('');
  const [selectedGroupId, setSelectedGroupId] = useState<string | null>(null);
  const onlineAccounts = accounts.filter((account) => account.status === 'online');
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

  async function createGroup(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    setBusy(true);
    setError('');
    try {
      const response = await apiFetch(`${API_URL}/api/groups`, {
        method: 'POST',
        headers: {
          authorization: `Bearer ${accessToken}`,
          'content-type': 'application/json',
        },
        body: JSON.stringify({ creatorAccountId, memberAccountIds }),
      });
      if (!response.ok) {
        const body = (await response.json().catch(() => null)) as {
          error?: { message?: string };
        } | null;
        throw new Error(body?.error?.message ?? `创建任务失败 (${response.status})`);
      }
      const { jobId } = (await response.json()) as { jobId: string };
      await waitForJob(jobId, accessToken);
      await queryClient.invalidateQueries({ queryKey: ['groups'] });
      setMemberAccountIds([]);
    } catch (requestError) {
      setError(requestError instanceof Error ? requestError.message : '建群失败');
    } finally {
      setBusy(false);
    }
  }

  async function toggleGroup(group: Group, key: 'agentEnabled' | 'autoKickEnabled') {
    setError('');
    const response = await apiFetch(`${API_URL}/api/groups/${group.id}`, {
      method: 'PATCH',
      headers: {
        authorization: `Bearer ${accessToken}`,
        'content-type': 'application/json',
      },
      body: JSON.stringify({ [key]: !group[key] }),
    });
    if (!response.ok) {
      setError('群组设置更新失败');
      return;
    }
    await queryClient.invalidateQueries({ queryKey: ['groups'] });
  }

  async function leaveAll(group: Group) {
    if (!window.confirm('确认让该群内所有服务账号退群？群主将在其他账号成功退出后最后退出。')) {
      return;
    }
    setLeavingGroupId(group.id);
    setError('');
    try {
      const response = await apiFetch(`${API_URL}/api/groups/${group.id}/leave-all`, {
        method: 'POST',
        headers: { authorization: `Bearer ${accessToken}` },
      });
      if (!response.ok) throw new Error('无法创建退群任务');
      const { jobId } = (await response.json()) as { jobId: string };
      await waitForJob(jobId, accessToken);
      await queryClient.invalidateQueries({ queryKey: ['groups'] });
    } catch (requestError) {
      setError(requestError instanceof Error ? requestError.message : '退群失败');
      await queryClient.invalidateQueries({ queryKey: ['groups'] });
    } finally {
      setLeavingGroupId(null);
    }
  }

  return (
    <section className="page-content" id="groups">
      <div className="page-heading">
        <div>
          <div className="eyebrow muted">GROUP OPERATIONS</div>
          <h1>群组管理</h1>
          <p>创建群组并为每个群配置 Agent 与成员管理策略。</p>
        </div>
        <button
          className="secondary-button"
          onClick={() => void groupsQuery.refetch()}
          disabled={groupsQuery.isFetching}
        >
          <span className={groupsQuery.isFetching ? 'spin' : ''}>↻</span> 刷新
        </button>
      </div>

      {canEdit && (
        <div className="group-create-card">
          <div className="section-heading">
            <div>
              <h2>创建群组</h2>
              <p>需要一位群主和至少一位在线成员。首位成员将被提升为管理员。</p>
            </div>
            <span className="table-count">持久任务</span>
          </div>
          {onlineAccounts.length < 2 ? (
            <div className="empty-state">至少连接两个服务账号后才能创建群组。</div>
          ) : (
            <form className="group-create-form" onSubmit={(event) => void createGroup(event)}>
              <label>
                群主账号
                <select
                  required
                  value={creatorAccountId}
                  onChange={(event) => {
                    setCreatorAccountId(event.target.value);
                    setMemberAccountIds((members) =>
                      members.filter((id) => id !== event.target.value),
                    );
                  }}
                >
                  <option value="">选择在线账号</option>
                  {onlineAccounts.map((account) => (
                    <option key={account.id} value={account.id}>
                      {account.id.slice(0, 8)}
                    </option>
                  ))}
                </select>
              </label>
              <fieldset>
                <legend>群成员（至少一位）</legend>
                <div className="member-options">
                  {onlineAccounts
                    .filter((account) => account.id !== creatorAccountId)
                    .map((account) => (
                      <label className="member-option" key={account.id}>
                        <input
                          type="checkbox"
                          checked={memberAccountIds.includes(account.id)}
                          onChange={(event) =>
                            setMemberAccountIds((current) =>
                              event.target.checked
                                ? [...current, account.id]
                                : current.filter((id) => id !== account.id),
                            )
                          }
                        />
                        {account.id.slice(0, 8)}
                      </label>
                    ))}
                </div>
              </fieldset>
              <button
                className="primary-button create-group-button"
                type="submit"
                disabled={busy || !creatorAccountId || memberAccountIds.length === 0}
              >
                {busy ? '正在创建并等待网关确认…' : '创建群组'}
              </button>
            </form>
          )}
          {error && <div className="notice-error">{error}</div>}
        </div>
      )}

      <div className="section-heading group-list-heading">
        <div>
          <h2>群组列表</h2>
          <p>成员清单与状态来自本地持久化记录。</p>
        </div>
        <span className="table-count">{groupsQuery.data?.length ?? 0} GROUPS</span>
      </div>
      {groupsQuery.isLoading ? (
        <div className="empty-state">正在加载群组…</div>
      ) : groupsQuery.isError ? (
        <div className="empty-state">{groupsQuery.error.message}</div>
      ) : groupsQuery.data?.length ? (
        <div className="group-list">
          {groupsQuery.data.map((group, index) => (
            <article className="group-card" key={group.id}>
              <div className="group-card-top">
                <div className="group-avatar">{String(index + 1).padStart(2, '0')}</div>
                <div className="group-card-title">
                  <strong>群组 {String(index + 1).padStart(2, '0')}</strong>
                  <small>{group.gatewayGroupId ?? group.id}</small>
                </div>
                <span
                  className={`status-pill status-${group.status === 'active' ? 'online' : 'disconnected'}`}
                >
                  <i />{' '}
                  {group.status === 'active'
                    ? '活跃'
                    : group.status === 'left'
                      ? '已退出'
                      : '不可用'}
                </span>
              </div>
              <div className="group-members-line">{group.members.length} 位成员</div>
              <div className="group-member-list">
                {group.members.map((member) => (
                  <span key={member.platformUserId}>
                    {member.role === 'creator'
                      ? '群主'
                      : member.role === 'admin'
                        ? '管理员'
                        : '成员'}{' '}
                    · {member.accountId?.slice(0, 8) ?? member.platformUserId}
                  </span>
                ))}
              </div>
              {canEdit && (
                <div className="group-settings">
                  <label>
                    <input
                      type="checkbox"
                      checked={group.agentEnabled}
                      onChange={() => void toggleGroup(group, 'agentEnabled')}
                    />
                    启用 Agent
                  </label>
                  <label>
                    <input
                      type="checkbox"
                      checked={group.autoKickEnabled}
                      onChange={() => void toggleGroup(group, 'autoKickEnabled')}
                    />
                    允许 Agent 移除成员
                  </label>
                </div>
              )}
              <button
                className="table-action group-open-button"
                onClick={() => setSelectedGroupId(selectedGroupId === group.id ? null : group.id)}
              >
                {selectedGroupId === group.id ? '收起群聊' : '打开群聊'}
              </button>
              {canEdit && group.status === 'active' && (
                <button
                  className="table-action danger-action group-open-button"
                  disabled={leavingGroupId === group.id}
                  onClick={() => void leaveAll(group)}
                >
                  {leavingGroupId === group.id ? '退群任务执行中…' : '全部服务账号退群'}
                </button>
              )}
            </article>
          ))}
        </div>
      ) : (
        <div className="empty-state">还没有群组。连接至少两个服务账号后即可创建。</div>
      )}
      {selectedGroupId && groupsQuery.data?.find((group) => group.id === selectedGroupId) && (
        <GroupConversation
          key={selectedGroupId}
          group={groupsQuery.data.find((group) => group.id === selectedGroupId)!}
          accounts={accounts}
          accessToken={accessToken}
          canEdit={canEdit}
        />
      )}
    </section>
  );
}

function GroupConversation({
  group,
  accounts,
  accessToken,
  canEdit,
}: {
  group: Group;
  accounts: Account[];
  accessToken: string;
  canEdit: boolean;
}) {
  const queryClient = useQueryClient();
  const availableAccounts = accounts.filter(
    (account) =>
      account.status === 'online' &&
      group.members.some((member) => member.accountId === account.id),
  );
  const [accountId, setAccountId] = useState(availableAccounts[0]?.id ?? '');
  const [text, setText] = useState('');
  const [error, setError] = useState('');
  const [sending, setSending] = useState(false);
  const [olderPages, setOlderPages] = useState<Message[][]>([]);
  const [olderCursor, setOlderCursor] = useState<string | null>(null);
  const [loadingOlder, setLoadingOlder] = useState(false);
  const messagesQuery = useQuery({
    queryKey: ['messages', group.id],
    queryFn: async () => {
      const response = await apiFetch(`${API_URL}/api/groups/${group.id}/messages`, {
        headers: { authorization: `Bearer ${accessToken}` },
      });
      if (!response.ok) throw new Error('消息加载失败');
      return (await response.json()) as { items: Message[]; nextCursor: string | null };
    },
    refetchInterval: 2_000,
  });
  const agentRunsQuery = useQuery({
    queryKey: ['agent-runs', group.id],
    queryFn: async () => {
      const response = await apiFetch(`${API_URL}/api/groups/${group.id}/agent-runs?limit=5`, {
        headers: { authorization: `Bearer ${accessToken}` },
      });
      if (!response.ok) throw new Error('Agent 运行记录加载失败');
      return (await response.json()) as AgentRunSummary[];
    },
    refetchInterval: (query) =>
      query.state.data?.some((run) => run.status === 'running') ? 1_500 : 5_000,
  });

  async function sendMessage(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    if (!accountId || !text.trim()) return;
    setSending(true);
    setError('');
    try {
      const response = await apiFetch(`${API_URL}/api/groups/${group.id}/send`, {
        method: 'POST',
        headers: {
          authorization: `Bearer ${accessToken}`,
          'content-type': 'application/json',
        },
        body: JSON.stringify({ accountId, text }),
      });
      if (!response.ok) {
        const payload = (await response.json().catch(() => null)) as {
          error?: { message?: string };
        } | null;
        throw new Error(payload?.error?.message ?? `发送失败 (${response.status})`);
      }
      setText('');
      await queryClient.invalidateQueries({ queryKey: ['messages', group.id] });
    } catch (requestError) {
      setError(requestError instanceof Error ? requestError.message : '发送失败');
    } finally {
      setSending(false);
    }
  }

  async function downloadMedia(url: string) {
    const response = await apiFetch(`${API_URL}${url}`, {
      headers: { authorization: `Bearer ${accessToken}` },
    });
    if (!response.ok) throw new Error(`媒体下载失败 (${response.status})`);
    const blob = await response.blob();
    const objectUrl = URL.createObjectURL(blob);
    const link = document.createElement('a');
    link.href = objectUrl;
    link.download = `group-message-media${mediaFileExtension(blob.type)}`;
    link.click();
    window.setTimeout(() => URL.revokeObjectURL(objectUrl), 1_000);
  }

  async function loadEarlierMessages() {
    const cursor = olderCursor ?? messagesQuery.data?.nextCursor;
    if (!cursor || loadingOlder) return;
    setLoadingOlder(true);
    try {
      const response = await apiFetch(
        `${API_URL}/api/groups/${group.id}/messages?before=${encodeURIComponent(cursor)}`,
        { headers: { authorization: `Bearer ${accessToken}` } },
      );
      if (!response.ok) throw new Error('更早的消息加载失败');
      const page = (await response.json()) as { items: Message[]; nextCursor: string | null };
      setOlderPages((current) => [...current, page.items]);
      setOlderCursor(page.nextCursor);
    } catch (requestError) {
      setError(requestError instanceof Error ? requestError.message : '更早的消息加载失败');
    } finally {
      setLoadingOlder(false);
    }
  }

  const newestFirst: Message[] = [...(messagesQuery.data?.items ?? []), ...olderPages.flat()];
  const seenMessageIds = new Set<string>();
  const oldestFirst = newestFirst
    .filter((message) => {
      const key = message.clientMsgId ?? message.msgId ?? `${message.sentAt}:${message.text}`;
      if (seenMessageIds.has(key)) return false;
      seenMessageIds.add(key);
      return true;
    })
    .reverse();

  return (
    <section className="conversation-panel">
      <div className="section-heading">
        <div>
          <h2>群聊时间线</h2>
          <p>发送请求先进入持久队列，状态随后更新。</p>
        </div>
        <span className="table-count">{group.members.length} MEMBERS</span>
      </div>
      {!canEdit ? (
        <div className="empty-state">当前账号为只读权限。</div>
      ) : availableAccounts.length === 0 ? (
        <div className="empty-state">当前群组没有在线服务账号可供发送。</div>
      ) : (
        <form className="message-composer" onSubmit={(event) => void sendMessage(event)}>
          <select
            value={accountId}
            onChange={(event) => setAccountId(event.target.value)}
            aria-label="发送账号"
          >
            {availableAccounts.map((account) => (
              <option key={account.id} value={account.id}>
                {account.id.slice(0, 8)}
              </option>
            ))}
          </select>
          <input
            value={text}
            onChange={(event) => setText(event.target.value)}
            placeholder="写一条群消息…"
            maxLength={10_000}
          />
          <button className="primary-button" type="submit" disabled={sending || !text.trim()}>
            {sending ? '发送中…' : '发送'}
          </button>
        </form>
      )}
      {error && <div className="notice-error">{error}</div>}
      <div className="conversation-timeline">
        {messagesQuery.isLoading ? (
          <div className="empty-state">正在加载消息…</div>
        ) : oldestFirst.length ? (
          <>
            {(olderCursor ?? messagesQuery.data?.nextCursor) && (
              <button
                className="secondary-button load-earlier-button"
                onClick={() => void loadEarlierMessages()}
                disabled={loadingOlder}
              >
                {loadingOlder ? '正在加载…' : '加载更早消息'}
              </button>
            )}
            {oldestFirst.map((message) => (
              <article
                className={`message-bubble ${message.isOwn ? 'own-message' : ''}`}
                key={message.clientMsgId ?? message.msgId}
              >
                <div className="message-meta">
                  <span>
                    {message.isOwn ? '服务账号' : (message.senderPlatformUserId ?? '群成员')}
                  </span>
                  <time>{new Date(message.sentAt).toLocaleTimeString()}</time>
                </div>
                <p>{message.text}</p>
                {message.mediaDownloadStatus !== 'none' && (
                  <small className="message-status">
                    {message.mediaUrl ? (
                      <button
                        className="table-action"
                        onClick={() =>
                          void downloadMedia(message.mediaUrl!).catch((downloadError: unknown) =>
                            setError(
                              downloadError instanceof Error
                                ? downloadError.message
                                : '媒体下载失败',
                            ),
                          )
                        }
                      >
                        下载媒体附件
                      </button>
                    ) : (
                      `媒体${message.mediaDownloadStatus === 'pending' ? '下载中' : '暂不可用'}`
                    )}
                  </small>
                )}
                {message.isOwn && (
                  <small
                    className={
                      message.deliveryStatus === 'failed' ? 'message-failed' : 'message-status'
                    }
                  >
                    {message.deliveryStatus}
                    {message.failCode ? ` · ${message.failCode}` : ''}
                  </small>
                )}
              </article>
            ))}
          </>
        ) : (
          <div className="empty-state">还没有消息，发送第一条消息开始演示。</div>
        )}
      </div>
      <section className="sequence-card group-agent-runs">
        <div className="section-heading">
          <div>
            <h2>最近 Agent 运行</h2>
            <p>展示该群最近 5 次运行；受阻运行需要人工处理。</p>
          </div>
          <span className="table-count">{agentRunsQuery.data?.length ?? 0} RUNS</span>
        </div>
        {agentRunsQuery.isLoading ? (
          <div className="empty-state">正在加载 Agent 运行…</div>
        ) : agentRunsQuery.isError ? (
          <div className="notice-error">{agentRunsQuery.error.message}</div>
        ) : agentRunsQuery.data?.length ? (
          <div className="agent-run-items">
            {agentRunsQuery.data.map((run) => (
              <article
                className={`agent-run-item ${run.status === 'blocked' ? 'agent-run-blocked' : ''}`}
                key={run.id}
              >
                <span className={`status-pill status-${run.status}`}>
                  <i />
                  {agentRunStatusLabel(run.status)}
                </span>
                <strong>
                  {run.status === 'blocked' ? '需要人工处理 · ' : ''}
                  {run.summary || run.finishReason || '运行中'}
                </strong>
                <small>
                  {new Date(run.startedAt).toLocaleString()} · {run.stepCount} 步
                </small>
              </article>
            ))}
          </div>
        ) : (
          <div className="empty-state">该群还没有 Agent 运行记录。</div>
        )}
      </section>
    </section>
  );
}

function mediaFileExtension(mimeType: string): string {
  const extensions: Record<string, string> = {
    'image/jpeg': '.jpg',
    'image/png': '.png',
    'image/gif': '.gif',
    'image/webp': '.webp',
    'audio/mpeg': '.mp3',
    'audio/ogg': '.ogg',
    'video/mp4': '.mp4',
    'application/pdf': '.pdf',
  };
  return extensions[mimeType] ?? '';
}

function agentRunStatusLabel(status: AgentRunSummary['status']): string {
  const labels: Record<AgentRunSummary['status'], string> = {
    running: '运行中',
    finished: '已完成',
    failed: '失败',
    blocked: '受阻',
    cancelled: '已取消',
  };
  return labels[status];
}

async function waitForJob(jobId: string, accessToken: string): Promise<void> {
  for (let attempt = 0; attempt < 120; attempt += 1) {
    await new Promise((resolve) => setTimeout(resolve, 500));
    const response = await apiFetch(`${API_URL}/api/jobs/${jobId}`, {
      headers: { authorization: `Bearer ${accessToken}` },
    });
    if (!response.ok) throw new Error('查询建群任务失败');
    const job = (await response.json()) as {
      status: 'running' | 'finished' | 'failed';
      errors: Array<{ step: string; code: string }>;
    };
    if (job.status === 'finished') return;
    if (job.status === 'failed') {
      const failure = job.errors[0];
      throw new Error(failure ? `${failure.step}: ${failure.code}` : '建群任务失败');
    }
  }
  throw new Error('建群仍在后台执行，可稍后刷新群组列表。');
}
