import { createHash } from 'node:crypto';
import type { IncomingMessage } from 'node:http';
import type { Duplex } from 'node:stream';
import type { FastifyInstance } from 'fastify';
import { getDatabase } from '@platform/database';
import { sql } from 'kysely';
import type { AppConfig } from './config.js';

const websocketGuid = '258EAFA5-E914-47DA-95CA-C5AB0DC85B11';
const maxFrameBytes = 64 * 1024;
const maxSocketBufferBytes = 1024 * 1024;
const db = getDatabase();

type SocketState = {
  authenticated: boolean;
  cursor: string;
  buffer: Buffer;
  polling: boolean;
  pollTimer: NodeJS.Timeout | null;
  closed: boolean;
};

type WsEvent = { seq: string | number; type: string; payload: unknown };

export function registerRealtime(app: FastifyInstance, config: AppConfig): void {
  const clients = new Set<Duplex>();

  app.server.on('upgrade', (request, socket, head) => {
    if (!isWebSocketRequest(request, config.WEB_ORIGIN)) {
      socket.end('HTTP/1.1 400 Bad Request\r\nConnection: close\r\n\r\n');
      return;
    }

    const key = request.headers['sec-websocket-key'];
    if (typeof key !== 'string') {
      socket.end('HTTP/1.1 400 Bad Request\r\nConnection: close\r\n\r\n');
      return;
    }

    const accept = createHash('sha1').update(`${key}${websocketGuid}`).digest('base64');
    socket.write(
      [
        'HTTP/1.1 101 Switching Protocols',
        'Upgrade: websocket',
        'Connection: Upgrade',
        `Sec-WebSocket-Accept: ${accept}`,
        '\r\n',
      ].join('\r\n'),
    );

    const state: SocketState = {
      authenticated: false,
      cursor: '0',
      buffer: Buffer.alloc(0),
      polling: false,
      pollTimer: null,
      closed: false,
    };
    clients.add(socket);
    socket.on('data', (chunk: Buffer) => {
      state.buffer = Buffer.concat([state.buffer, chunk]);
      if (state.buffer.length > maxSocketBufferBytes) {
        closeSocket(socket, state, 1009, 'Input buffer is too large');
        return;
      }
      parseFrames(socket, state);
    });
    socket.on('close', () => disposeSocket(socket, state, clients));
    socket.on('error', () => disposeSocket(socket, state, clients));
    if (head.length > 0) socket.emit('data', head);
  });

  app.addHook('onClose', async () => {
    for (const socket of clients) socket.destroy();
    clients.clear();
  });
}

function isWebSocketRequest(request: IncomingMessage, expectedOrigin: string): boolean {
  const requestUrl = new URL(request.url ?? '/', 'http://localhost');
  const origin = request.headers.origin;
  return (
    request.method === 'GET' &&
    requestUrl.pathname === '/ws' &&
    request.headers.upgrade?.toLowerCase() === 'websocket' &&
    request.headers.connection
      ?.toLowerCase()
      .split(',')
      .some((part) => part.trim() === 'upgrade') === true &&
    (origin === undefined || origin === expectedOrigin)
  );
}

function parseFrames(socket: Duplex, state: SocketState): void {
  while (!state.closed && state.buffer.length >= 2) {
    const first = state.buffer[0] ?? 0;
    const second = state.buffer[1] ?? 0;
    const final = (first & 0x80) !== 0;
    const opcode = first & 0x0f;
    const masked = (second & 0x80) !== 0;
    let payloadLength = second & 0x7f;
    let offset = 2;

    if (!masked || !final) {
      closeSocket(socket, state, 1002, 'Invalid client frame');
      return;
    }
    if (payloadLength === 126) {
      if (state.buffer.length < 4) return;
      payloadLength = state.buffer.readUInt16BE(2);
      offset = 4;
    } else if (payloadLength === 127) {
      if (state.buffer.length < 10) return;
      const length = state.buffer.readBigUInt64BE(2);
      if (length > BigInt(maxFrameBytes)) {
        closeSocket(socket, state, 1009, 'Frame is too large');
        return;
      }
      payloadLength = Number(length);
      offset = 10;
    }
    if (payloadLength > maxFrameBytes) {
      closeSocket(socket, state, 1009, 'Frame is too large');
      return;
    }
    if (state.buffer.length < offset + 4 + payloadLength) return;

    const mask = state.buffer.subarray(offset, offset + 4);
    const payloadStart = offset + 4;
    const payload = Buffer.from(state.buffer.subarray(payloadStart, payloadStart + payloadLength));
    for (let index = 0; index < payload.length; index += 1) {
      payload[index] = payload[index]! ^ mask[index % 4]!;
    }
    state.buffer = state.buffer.subarray(payloadStart + payloadLength);

    if (opcode === 0x8) {
      closeSocket(socket, state, 1000, 'Connection closed');
    } else if (opcode === 0x9) {
      writeFrame(socket, 0x0a, payload);
    } else if (opcode === 0x1) {
      void handleTextMessage(socket, state, payload.toString('utf8'));
    } else if (opcode !== 0x0a) {
      closeSocket(socket, state, 1003, 'Only text frames are supported');
    }
  }
}

async function handleTextMessage(socket: Duplex, state: SocketState, text: string): Promise<void> {
  if (state.closed) return;
  if (state.authenticated) {
    let message: unknown;
    try {
      message = JSON.parse(text) as unknown;
    } catch {
      closeSocket(socket, state, 1007, 'Invalid JSON');
      return;
    }
    if (isObject(message) && message.type === 'ping') {
      writeJson(socket, { type: 'pong' });
    }
    return;
  }

  let authMessage: unknown;
  try {
    authMessage = JSON.parse(text) as unknown;
  } catch {
    closeSocket(socket, state, 1007, 'Authentication frame must be JSON');
    return;
  }
  if (
    !isObject(authMessage) ||
    authMessage.type !== 'auth' ||
    typeof authMessage.accessToken !== 'string' ||
    !isSequenceCursor(authMessage.sinceSeq)
  ) {
    closeSocket(socket, state, 1008, 'Authentication is required first');
    return;
  }

  const tokenHash = createHash('sha256').update(authMessage.accessToken).digest('hex');
  const token = await sql<{ expires_at: Date; revoked_at: Date | null }>`
    select token.expires_at, token.revoked_at
    from access_tokens as token
    join auth_sessions as session on session.id = token.session_id
    where token.token_hash = ${tokenHash}
      and token.expires_at > now() and token.revoked_at is null
      and session.expires_at > now() and session.revoked_at is null
  `
    .execute(db)
    .catch(() => null);
  if (!token?.rows[0]) {
    closeSocket(socket, state, 1008, 'Access token is invalid or expired');
    return;
  }

  state.authenticated = true;
  state.cursor = String(authMessage.sinceSeq);
  writeJson(socket, { type: 'auth', success: true, sinceSeq: state.cursor });
  state.pollTimer = setInterval(() => void publishPendingEvents(socket, state), 250);
  void publishPendingEvents(socket, state);
}

async function publishPendingEvents(socket: Duplex, state: SocketState): Promise<void> {
  if (state.closed || !state.authenticated || state.polling) return;
  if (socket.writableLength > maxSocketBufferBytes) {
    closeSocket(socket, state, 1008, 'Client is not consuming events');
    return;
  }

  state.polling = true;
  try {
    while (!state.closed) {
      const result = await sql<WsEvent>`
        select seq::text as seq, type, payload from ws_events
        where seq > ${state.cursor}::bigint
        order by seq asc limit 200
      `.execute(db);
      if (result.rows.length === 0) break;
      for (const event of result.rows) {
        if (state.closed) return;
        writeJson(socket, {
          type: 'event',
          seq: String(event.seq),
          eventType: event.type,
          payload: event.payload,
        });
        state.cursor = String(event.seq);
      }
      if (result.rows.length < 200) break;
    }
  } catch {
    closeSocket(socket, state, 1011, 'Event stream failed');
  } finally {
    state.polling = false;
  }
}

function writeJson(socket: Duplex, value: unknown): void {
  writeFrame(socket, 0x1, Buffer.from(JSON.stringify(value), 'utf8'));
}

function writeFrame(socket: Duplex, opcode: number, payload: Buffer): void {
  if (socket.destroyed) return;
  let header: Buffer;
  if (payload.length < 126) {
    header = Buffer.from([0x80 | opcode, payload.length]);
  } else if (payload.length <= 0xffff) {
    header = Buffer.alloc(4);
    header[0] = 0x80 | opcode;
    header[1] = 126;
    header.writeUInt16BE(payload.length, 2);
  } else {
    header = Buffer.alloc(10);
    header[0] = 0x80 | opcode;
    header[1] = 127;
    header.writeBigUInt64BE(BigInt(payload.length), 2);
  }
  socket.write(Buffer.concat([header, payload]));
}

function closeSocket(socket: Duplex, state: SocketState, code: number, reason: string): void {
  if (state.closed) return;
  const reasonBytes = Buffer.from(reason, 'utf8').subarray(0, 120);
  const payload = Buffer.alloc(2 + reasonBytes.length);
  payload.writeUInt16BE(code, 0);
  reasonBytes.copy(payload, 2);
  writeFrame(socket, 0x8, payload);
  state.closed = true;
  if (state.pollTimer) clearInterval(state.pollTimer);
  socket.end();
}

function disposeSocket(socket: Duplex, state: SocketState, clients: Set<Duplex>): void {
  state.closed = true;
  if (state.pollTimer) clearInterval(state.pollTimer);
  clients.delete(socket);
}

function isObject(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null;
}

function isSequenceCursor(value: unknown): value is number | string {
  if (typeof value === 'number') return Number.isSafeInteger(value) && value >= 0;
  return typeof value === 'string' && /^\d{1,19}$/.test(value) && BigInt(value) >= 0n;
}
