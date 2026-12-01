const API_URL = import.meta.env.VITE_API_URL ?? '';

let accessToken: string | null = null;
let refreshRequest: Promise<string | null> | null = null;
const tokenListeners = new Set<(token: string | null) => void>();

export function setAccessToken(token: string | null): void {
  accessToken = token;
  for (const listener of tokenListeners) listener(token);
}

export function subscribeAccessToken(listener: (token: string | null) => void): () => void {
  tokenListeners.add(listener);
  return () => tokenListeners.delete(listener);
}

export async function refreshAccessToken(): Promise<string | null> {
  if (refreshRequest) return refreshRequest;
  refreshRequest = fetch(`${API_URL}/api/auth/refresh`, {
    method: 'POST',
    credentials: 'include',
  })
    .then(async (response) => {
      if (!response.ok) return null;
      const body = (await response.json()) as { accessToken?: unknown };
      if (typeof body.accessToken !== 'string') return null;
      setAccessToken(body.accessToken);
      return body.accessToken;
    })
    .catch(() => null)
    .finally(() => {
      refreshRequest = null;
    });
  return refreshRequest;
}

export async function apiFetch(
  input: RequestInfo | URL,
  init: RequestInit = {},
): Promise<Response> {
  const headers = new Headers(init.headers);
  if (accessToken) headers.set('authorization', `Bearer ${accessToken}`);
  const request = { ...init, headers, credentials: init.credentials ?? 'include' };
  const response = await fetch(input, request);
  const url = typeof input === 'string' ? input : input instanceof URL ? input.href : input.url;
  if (response.status !== 401 || url.includes('/api/auth/')) return response;

  const refreshed = await refreshAccessToken();
  if (!refreshed) {
    setAccessToken(null);
    return response;
  }
  headers.set('authorization', `Bearer ${refreshed}`);
  return fetch(input, { ...request, headers });
}
