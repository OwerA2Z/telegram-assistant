import { memo, useSyncExternalStore } from "react";
import dayjs from "dayjs";

export interface BatchCountdownProps {
  nextRoundAt?: string | null;
  prefix?: string;
  suffix?: string;
}

let currentNowMs = Date.now();
const listeners = new Set<() => void>();
let timerId: number | null = null;

function subscribeTick(listener: () => void): () => void {
  if (listeners.size === 0) {
    currentNowMs = Date.now();
    timerId = window.setInterval(() => {
      currentNowMs = Date.now();
      listeners.forEach((fn) => fn());
    }, 1000);
  }
  listeners.add(listener);
  return () => {
    listeners.delete(listener);
    if (listeners.size === 0 && timerId !== null) {
      window.clearInterval(timerId);
      timerId = null;
    }
  };
}

function noopSubscribe(): () => void {
  return () => {};
}

function getTickSnapshot(): number {
  return currentNowMs;
}

export function formatBatchCountdown(
  nextRoundAt?: string | null,
  nowMs: number = Date.now()
): string {
  if (!nextRoundAt) return "";
  const targetMs = dayjs(nextRoundAt).valueOf();
  if (!Number.isFinite(targetMs)) return "";
  const diffSec = Math.max(0, Math.ceil((targetMs - nowMs) / 1000));
  if (diffSec < 60) return `${diffSec}秒后`;
  const mins = Math.floor(diffSec / 60);
  const secs = diffSec % 60;
  return secs > 0 ? `${mins}分${secs}秒后` : `${mins}分钟后`;
}

export const BatchCountdown = memo(function BatchCountdown({
  nextRoundAt,
  prefix = "",
  suffix = "",
}: BatchCountdownProps) {
  const hasValidTarget = Boolean(
    nextRoundAt && Number.isFinite(dayjs(nextRoundAt).valueOf())
  );
  const nowMs = useSyncExternalStore(
    hasValidTarget ? subscribeTick : noopSubscribe,
    getTickSnapshot,
    getTickSnapshot
  );

  if (!hasValidTarget) return null;
  const text = formatBatchCountdown(nextRoundAt, nowMs);
  if (!text) return null;

  return (
    <>
      {prefix}
      {text}
      {suffix}
    </>
  );
});
