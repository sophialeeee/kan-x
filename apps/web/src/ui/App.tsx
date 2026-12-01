import { useEffect, useMemo, useState } from 'react';
import { useQuery, useQueryClient } from '@tanstack/react-query';
import { GroupsPage } from './GroupsPage.js';
import { SequencesPage } from './SequencesPage.js';
import { AgentRunsPage } from './AgentRunsPage.js';
import {
  apiFetch,
  refreshAccessToken,
  setAccessToken,
  subscribeAccessToken,
} from '../api-client.js';

type Account = {
  id: string;
  status: 'idle' | 'online' | 'rate_limited' | 'disconnected' | 'suspended' | 'session_expired';
  platformUserId: string | null;
  rateLimitedUntil: string | null;
};
type User = { id: string; username: string; role: 'admin' | 'viewer' };
type Session = { accessToken: string; user: User };

const API_URL = import.meta.env.VITE_API_URL ?? '';
let restoreSessionRequest: Promise<Session | null> | null = null;

function restoreSession(): Promise<Session | null> {
  if (restoreSessionRequest) return restoreSessionRequest;
  restoreSessionRequest = refreshAccessToken()
    .then(async (accessToken) => {
      if (!accessToken) return null;
      const meResponse = await apiFetch(`${API_URL}/api/auth/me`);
      if (!meResponse.ok) return null;
      const me = (await meResponse.json()) as { user: User };
      return { accessToken, user: me.user };
    })
    .catch(() => null);
  return restoreSessionRequest;
}

async function readError(response: Response): Promise<Error> {
  const payload = (await response.json().catch(() => null)) as {
    error?: { message?: string };
  } | null;
  return new Error(payload?.error?.message ?? `Request failed (${response.status})`);
}

export function App() {
  const [session, setSession] = useState<Session | null>(null);
  const [page, setPage] = useState<'accounts' | 'groups' | 'sequences' | 'agents'>('accounts');
  const [authReady, setAuthReady] = useState(false);
  const [busyId, setBusyId] = useState<string | null>(null);
  const [error, setError] = useState('');
  const queryClient = useQueryClient();

  useEffect(() => {
    let active = true;
    void restoreSession().then((nextSession) => {
      if (!active) return;
      setSession(nextSession);
      setAuthReady(true);
    });
    return () => {
      active = false;
    };
  }, []);

  useEffect(
    () =>
      subscribeAccessToken((accessToken) => {
        setSession((current) => {
          if (!accessToken) return null;
          return current ? { ...current, accessToken } : current;
        });
      }),
    [],
  );

  useEffect(() => {
    if (!session) return;
    const accessToken = session.accessToken;
    let active = true;
    let socket: WebSocket | null = null;
    let reconnectTimer: number | null = null;

    function connect() {
      if (!active) return;
      socket = new WebSocket(
        `${window.location.protocol === 'https:' ? 'wss:' : 'ws:'}//${window.location.host}/ws`,
      );
      socket.addEventListener('open', () => {
        const sinceSeq = localStorage.getItem('orbit.wsSeq') ?? '0';
        socket?.send(JSON.stringify({ type: 'auth', accessToken, sinceSeq }));
      });
      socket.addEventListener('message', (message) => {
        let event: unknown;
        try {
          event = JSON.parse(String(message.data)) as unknown;
        } catch {
          return;
        }
        if (typeof event !== 'object' || event === null || !('type' in event)) return;
        if (event.type === 'event' && 'seq' in event && typeof event.seq === 'string') {
          if (!/^\d+$/.test(event.seq)) return;
          localStorage.setItem('orbit.wsSeq', event.seq);
          void queryClient.invalidateQueries();
        }
      });
      socket.addEventListener('close', (event) => {
        if (!active) return;
        if (event.code === 1008) {
          void refreshAccessToken();
          return;
        }
        reconnectTimer = window.setTimeout(connect, 1_000);
      });
      socket.addEventListener('error', () => socket?.close());
    }

    connect();
    return () => {
      active = false;
      if (reconnectTimer !== null) window.clearTimeout(reconnectTimer);
      socket?.close();
    };
  }, [queryClient, session]);

  const accountQuery = useQuery({
    queryKey: ['accounts'],
    enabled: Boolean(session),
    queryFn: async () => {
      const response = await apiFetch(`${API_URL}/api/accounts`);
      if (!response.ok) throw await readError(response);
      return (await response.json()) as Account[];
    },
  });

  const onlineCount = useMemo(
    () => accountQuery.data?.filter((account) => account.status === 'online').length ?? 0,
    [accountQuery.data],
  );

  async function login(event: React.FormEvent<HTMLFormElement>) {
    event.preventDefault();
    setError('');
    const form = new FormData(event.currentTarget);
    const response = await fetch(`${API_URL}/api/auth/login`, {
      method: 'POST',
      credentials: 'include',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ username: form.get('username'), password: form.get('password') }),
    });
    if (!response.ok) {
      setError((await readError(response)).message);
      return;
    }
    const result = (await response.json()) as Omit<Session, 'user'> & { user: User };
    setAccessToken(result.accessToken);
    setSession({ accessToken: result.accessToken, user: result.user });
  }

  async function act(account: Account, action: 'connect' | 'disconnect' | 'suspend') {
    if (!session || session.user.role !== 'admin') return;
    setBusyId(account.id);
    setError('');
    try {
      let response: Response;
      if (action === 'connect') {
        response = await apiFetch(`${API_URL}/api/accounts/${account.id}/connect`, {
          method: 'POST',
          headers: { authorization: `Bearer ${session.accessToken}` },
          credentials: 'include',
        });
      } else {
        const to = action === 'suspend' ? 'suspended' : 'disconnected';
        response = await apiFetch(`${API_URL}/api/accounts/${account.id}/transition`, {
          method: 'POST',
          headers: {
            authorization: `Bearer ${session.accessToken}`,
            'content-type': 'application/json',
          },
          credentials: 'include',
          body: JSON.stringify({ expectedFrom: account.status, to }),
        });
      }
      if (!response.ok) throw await readError(response);
      await queryClient.invalidateQueries({ queryKey: ['accounts'] });
    } catch (requestError) {
      setError(requestError instanceof Error ? requestError.message : '操作失败');
    } finally {
      setBusyId(null);
    }
  }

  async function logout() {
    if (session) {
      await apiFetch(`${API_URL}/api/auth/logout`, {
        method: 'POST',
        headers: { authorization: `Bearer ${session.accessToken}` },
        credentials: 'include',
      });
    }
    setAccessToken(null);
    setSession(null);
    queryClient.clear();
  }

  if (!authReady) return <div className="loading-screen">正在恢复安全会话…</div>;

  if (!session) {
    return (
      <main className="login-shell">
        <div className="login-art">
          <div className="orbit orbit-one" />
          <div className="orbit orbit-two" />
          <div className="login-brand">
            <span className="brand-mark">O</span> ORBIT
          </div>
          <div className="login-copy">
            <div className="eyebrow">MESSAGING OPERATIONS</div>
            <h1>
              把复杂消息
              <br />
              变成清晰秩序。
            </h1>
            <p>连接账号、管理群组，让每条消息都有迹可循。</p>
          </div>
          <div className="login-footnote">可靠任务 · 实时事件 · 可恢复工作流</div>
        </div>
        <section className="login-panel">
          <div className="login-form-wrap">
            <div className="mobile-brand">
              <span className="brand-mark">O</span> ORBIT
            </div>
            <div className="eyebrow muted">WELCOME BACK</div>
            <h2>登录控制台</h2>
            <p className="form-subtitle">使用你的操作员账号继续。</p>
            <form onSubmit={(event) => void login(event)} className="login-form">
              <label>
                用户名
                <input name="username" autoComplete="username" placeholder="admin" required />
              </label>
              <label>
                密码
                <input
                  name="password"
                  type="password"
                  autoComplete="current-password"
                  placeholder="输入密码"
                  required
                />
              </label>
              {error && <div className="inline-error">{error}</div>}
              <button className="primary-button" type="submit">
                进入控制台 <span>↗</span>
              </button>
            </form>
            <div className="demo-hint">
              本地演示账号：<strong>admin / admin</strong> · viewer / viewer
            </div>
          </div>
          <div className="login-copyright">
            ORBIT PLATFORM <span>•</span> SECURE OPERATIONS
          </div>
        </section>
      </main>
    );
  }

  return (
    <div className="app-shell">
      <aside className="sidebar">
        <div className="sidebar-brand">
          <span className="brand-mark">O</span>
          <span>ORBIT</span>
        </div>
        <div className="workspace-label">WORKSPACE</div>
        <div className="workspace-card">
          <span className="workspace-avatar">L</span>
          <span>
            <strong>Local workspace</strong>
            <small>Development</small>
          </span>
          <span className="chevron">⌄</span>
        </div>
        <div className="nav-label">OPERATIONS</div>
        <nav className="sidebar-nav">
          <a
            className={`nav-item ${page === 'accounts' ? 'active' : ''}`}
            href="#accounts"
            onClick={(event) => {
              event.preventDefault();
              setPage('accounts');
            }}
          >
            <span className="nav-icon">◈</span>服务账号
            <span className="nav-count">{accountQuery.data?.length ?? '—'}</span>
          </a>
          <a
            className={`nav-item ${page === 'groups' ? 'active' : ''}`}
            href="#groups"
            onClick={(event) => {
              event.preventDefault();
              setPage('groups');
            }}
          >
            <span className="nav-icon">▦</span>群组管理
          </a>
          <a
            className={`nav-item ${page === 'sequences' ? 'active' : ''}`}
            href="#sequences"
            onClick={(event) => {
              event.preventDefault();
              setPage('sequences');
            }}
          >
            <span className="nav-icon">⌁</span>消息序列
          </a>
          <a
            className={`nav-item ${page === 'agents' ? 'active' : ''}`}
            href="#agents"
            onClick={(event) => {
              event.preventDefault();
              setPage('agents');
            }}
          >
            <span className="nav-icon">✳</span>Agent 运行
          </a>
        </nav>
        <div className="sidebar-bottom">
          <div className="connection">
            <i /> 所有服务正常
          </div>
          <div className="profile">
            <div className="profile-avatar">{session.user.username.slice(0, 1).toUpperCase()}</div>
            <div className="profile-info">
              <strong>{session.user.username}</strong>
              <small>{session.user.role === 'admin' ? '管理员' : '只读成员'}</small>
            </div>
            <button className="icon-button" onClick={() => void logout()} title="退出登录">
              ↗
            </button>
          </div>
        </div>
      </aside>
      <main className="main-content">
        <header className="topbar">
          <div className="breadcrumbs">
            控制台 <span>/</span>{' '}
            <strong>
              {
                {
                  accounts: '服务账号',
                  groups: '群组管理',
                  sequences: '消息序列',
                  agents: 'Agent 运行',
                }[page]
              }
            </strong>
          </div>
          <div className="topbar-right">
            <span className="live-indicator">
              <i /> LIVE
            </span>
            <div className="topbar-divider" />
            <span className="today">消息运营中心</span>
          </div>
        </header>
        <section className="page-content" id="accounts" hidden={page !== 'accounts'}>
          <div className="page-heading">
            <div>
              <div className="eyebrow muted">ACCOUNT MANAGEMENT</div>
              <h1>服务账号</h1>
              <p>管理平台连接状态，查看限流与账号健康情况。</p>
            </div>
            <button
              className="secondary-button"
              onClick={() => void accountQuery.refetch()}
              disabled={accountQuery.isFetching}
            >
              <span className={accountQuery.isFetching ? 'spin' : ''}>↻</span> 刷新状态
            </button>
          </div>
          <div className="stats-grid">
            <div className="stat-card">
              <div className="stat-label">
                全部账号 <span>◈</span>
              </div>
              <div className="stat-value">
                {accountQuery.data?.length ?? '—'}
                <small>个</small>
              </div>
              <div className="stat-caption">已纳入工作区管理</div>
            </div>
            <div className="stat-card">
              <div className="stat-label">
                在线账号 <span className="green-icon">●</span>
              </div>
              <div className="stat-value">
                {onlineCount}
                <small>个</small>
              </div>
              <div className="stat-caption">
                <b className="green-text">
                  {accountQuery.data?.length
                    ? Math.round((onlineCount / accountQuery.data.length) * 100)
                    : 0}
                  %
                </b>{' '}
                当前可用
              </div>
            </div>
            <div className="stat-card">
              <div className="stat-label">
                需要关注 <span className="amber-icon">△</span>
              </div>
              <div className="stat-value">
                {accountQuery.data?.filter(
                  (item) =>
                    item.status === 'rate_limited' ||
                    item.status === 'session_expired' ||
                    item.status === 'suspended',
                ).length ?? '—'}
                <small>个</small>
              </div>
              <div className="stat-caption">限流或终态账号</div>
            </div>
          </div>
          <div className="section-heading">
            <div>
              <h2>账号列表</h2>
              <p>账号状态由网关事件和操作记录共同维护。</p>
            </div>
            <span className="table-count">{accountQuery.data?.length ?? 0} ACCOUNTS</span>
          </div>
          {error && <div className="notice-error">{error}</div>}
          <div className="table-card">
            <div className="table-head">
              <span>账号</span>
              <span>状态</span>
              <span>平台用户 ID</span>
              <span>限流恢复时间</span>
              <span>操作</span>
            </div>
            {accountQuery.isLoading ? (
              <div className="empty-state">正在加载账号…</div>
            ) : accountQuery.isError ? (
              <div className="empty-state">{accountQuery.error.message}</div>
            ) : (
              accountQuery.data?.map((account, index) => (
                <div className="table-row" key={account.id}>
                  <div className="account-cell">
                    <div className={`account-avatar avatar-${index % 4}`}>
                      {String(index + 1).padStart(2, '0')}
                    </div>
                    <div>
                      <strong>服务账号 {String(index + 1).padStart(2, '0')}</strong>
                      <small>{account.id.slice(0, 8)} · 本地实例</small>
                    </div>
                  </div>
                  <div>
                    <span className={`status-pill status-${account.status}`}>
                      <i />
                      {statusLabel(account.status)}
                    </span>
                  </div>
                  <div className="mono-cell">
                    {account.platformUserId ?? <span className="muted-cell">尚未连接</span>}
                  </div>
                  <div className="time-cell">
                    {account.rateLimitedUntil ? (
                      new Date(account.rateLimitedUntil).toLocaleString()
                    ) : (
                      <span className="muted-cell">—</span>
                    )}
                  </div>
                  <div className="row-actions">
                    {(session.user.role === 'admin' && account.status === 'idle') ||
                    (session.user.role === 'admin' && account.status === 'disconnected') ? (
                      <button
                        className="table-action"
                        disabled={busyId === account.id}
                        onClick={() => void act(account, 'connect')}
                      >
                        连接
                      </button>
                    ) : null}
                    {session.user.role === 'admin' && account.status === 'online' ? (
                      <>
                        <button
                          className="table-action"
                          disabled={busyId === account.id}
                          onClick={() => void act(account, 'disconnect')}
                        >
                          断开
                        </button>
                        <button
                          className="table-action danger-action"
                          disabled={busyId === account.id}
                          onClick={() => void act(account, 'suspend')}
                        >
                          停用
                        </button>
                      </>
                    ) : null}
                    {session.user.role === 'viewer' && <span className="muted-cell">只读</span>}
                  </div>
                </div>
              ))
            )}
          </div>
          <div className="footnote">
            <span>ⓘ</span> 状态更新为事务性记录；账号终态不可逆，需通过外部平台处理账号恢复。
          </div>
        </section>
        {page === 'groups' && (
          <GroupsPage
            accessToken={session.accessToken}
            accounts={accountQuery.data ?? []}
            canEdit={session.user.role === 'admin'}
          />
        )}
        {page === 'sequences' && (
          <SequencesPage
            accessToken={session.accessToken}
            canEdit={session.user.role === 'admin'}
          />
        )}
        {page === 'agents' && <AgentRunsPage accessToken={session.accessToken} />}
      </main>
    </div>
  );
}

function statusLabel(status: Account['status']): string {
  const labels: Record<Account['status'], string> = {
    idle: '空闲',
    online: '在线',
    rate_limited: '限流中',
    disconnected: '已断开',
    suspended: '已停用',
    session_expired: '会话失效',
  };
  return labels[status];
}
