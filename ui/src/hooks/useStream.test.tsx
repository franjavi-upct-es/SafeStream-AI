// ui/src/hooks/useStream.test.tsx

import { act, renderHook } from '@testing-library/react';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';

import { FakeSocket } from '../test/fixtures';
import { backoff, streamUrl, useStream } from './useStream';

describe('useStream', () => {
  beforeEach(() => {
    FakeSocket.instances = [];
    vi.useFakeTimers();
  });
  afterEach(() => vi.useRealTimers());

  const start = (onMessage = vi.fn(), onResync = vi.fn()) =>
    renderHook(() =>
      useStream('ssk_key', {
        onMessage,
        onResync,
        url: 'ws://test/ws/stream',
        socketFactory: FakeSocket.factory,
        baseDelayMs: 100,
      }),
    );

  it('authenticates in the first frame and goes live', () => {
    const onMessage = vi.fn();
    const { result } = start(onMessage);
    const socket = FakeSocket.latest();
    expect(socket.url).toBe('ws://test/ws/stream');
    act(() => socket.open());
    expect(JSON.parse(socket.sent[0] ?? '{}')).toEqual({
      type: 'auth',
      api_key: 'ssk_key',
    });
    expect(result.current).toBe('connecting');
    act(() => socket.receive({ type: 'ready', client: 'fran' }));
    expect(result.current).toBe('live');
    act(() =>
      socket.receive({ type: 'decision', v: 1, data: { event_id: 'e' } }),
    );
    act(() => socket.receive({ type: 'ping' }));
    expect(onMessage).toHaveBeenCalledTimes(1);
  });

  it('reconnects with backoff and asks for a resync', () => {
    const onResync = vi.fn();
    const { result } = start(vi.fn(), onResync);
    act(() => {
      FakeSocket.latest().open();
      FakeSocket.latest().receive({ type: 'ready' });
    });
    act(() => FakeSocket.latest().drop(1006));
    expect(result.current).toBe('reconnecting');
    act(() => vi.advanceTimersByTime(200));
    expect(FakeSocket.instances).toHaveLength(2);
    act(() => {
      FakeSocket.latest().open();
      FakeSocket.latest().receive({ type: 'ready' });
    });
    expect(onResync).toHaveBeenCalledTimes(1);
    expect(result.current).toBe('live');
  });

  it('stops retrying when the key is refused', () => {
    const { result } = start();
    act(() => FakeSocket.latest().drop(4401));
    expect(result.current).toBe('refused');
    act(() => vi.advanceTimersByTime(60_000));
    expect(FakeSocket.instances).toHaveLength(1);
  });

  it('closes the socket on unmount', () => {
    const { unmount } = start();
    unmount();
    expect(FakeSocket.latest().closedWith).toBe(1000);
  });
});

describe('stream helpers', () => {
  it('derives ws or wss from the page', () => {
    expect(streamUrl({ protocol: 'https:', host: 'mod.example' })).toBe(
      'wss://mod.example/ws/stream',
    );
    expect(streamUrl({ protocol: 'http:', host: 'localhost:3000' })).toBe(
      'ws://localhost:3000/ws/stream',
    );
  });

  it('caps and jitters the backoff', () => {
    expect(backoff(0, 1000, () => 0)).toBe(500);
    expect(backoff(0, 1000, () => 1)).toBe(1000);
    expect(backoff(20, 1000, () => 1)).toBe(30_000);
  });
});
