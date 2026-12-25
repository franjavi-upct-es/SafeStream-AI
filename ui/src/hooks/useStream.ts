// ui/src/hooks/useStream.ts
// The live decision stream (WS /ws/stream). The key goes in the first frame,
// never in the URL. Lost connections retry with capped, jittered backoff;
// after a reconnect `onResync` runs so the caller can reload from REST,
// because pub/sub may have dropped messages in between.

import { useEffect, useRef, useState } from 'react';

import type { LiveMessage } from '../api/types';

export type StreamStatus = 'connecting' | 'live' | 'reconnecting' | 'refused';

export interface StreamOptions {
  onMessage: (message: LiveMessage) => void;
  onResync?: () => void;
  url?: string;
  socketFactory?: (url: string) => WebSocket;
  baseDelayMs?: number;
}

const REFUSED = new Set([4401, 4403]);
const MAX_DELAY_MS = 30_000;

export function streamUrl(
  location: Pick<Location, 'protocol' | 'host'> = window.location,
): string {
  return `${location.protocol === 'https:' ? 'wss' : 'ws'}://${location.host}/ws/stream`;
}

export function backoff(
  attempt: number,
  baseMs: number,
  random: () => number = Math.random,
): number {
  const ceiling = Math.min(MAX_DELAY_MS, baseMs * 2 ** attempt);
  return Math.round(ceiling / 2 + (random() * ceiling) / 2);
}

export function useStream(
  apiKey: string,
  options: StreamOptions,
): StreamStatus {
  const [status, setStatus] = useState<StreamStatus>('connecting');
  const latest = useRef(options);
  useEffect(() => {
    latest.current = options;
  });

  useEffect(() => {
    const {
      url = streamUrl(),
      socketFactory = (u) => new WebSocket(u),
      baseDelayMs = 1000,
    } = latest.current;
    let socket: WebSocket | null = null;
    let timer: ReturnType<typeof setTimeout> | undefined;
    let attempt = 0;
    let everLive = false;
    let stopped = false;

    const connect = () => {
      socket = socketFactory(url);
      socket.onopen = () =>
        socket?.send(JSON.stringify({ type: 'auth', api_key: apiKey }));
      socket.onmessage = (event: MessageEvent<string>) => {
        let message: { type?: string };
        try {
          message = JSON.parse(event.data) as { type?: string };
        } catch {
          return;
        }
        if (message.type === 'ready') {
          if (everLive) latest.current.onResync?.();
          everLive = true;
          attempt = 0;
          setStatus('live');
        } else if (message.type === 'decision' || message.type === 'review') {
          latest.current.onMessage(message as LiveMessage);
        }
      };
      socket.onclose = (event: CloseEvent) => {
        if (stopped) return;
        if (REFUSED.has(event.code)) {
          setStatus('refused');
          return;
        }
        setStatus('reconnecting');
        timer = setTimeout(connect, backoff(attempt++, baseDelayMs));
      };
    };

    connect();
    return () => {
      stopped = true;
      clearTimeout(timer);
      socket?.close(1000);
    };
  }, [apiKey]);

  return status;
}
