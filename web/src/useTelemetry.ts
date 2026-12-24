import { useEffect, useState } from "react";
import type { AdminSnapshot, FlowEvent, ObservedFlowEvent } from "./types";

const EVENT_LIMIT = 128;

export function useTelemetry(live: boolean) {
  const [snapshot, setSnapshot] = useState<AdminSnapshot>();
  const [events, setEvents] = useState<ObservedFlowEvent[]>([]);
  const [error, setError] = useState("");
  const [connected, setConnected] = useState(false);
  const [updatedAt, setUpdatedAt] = useState<Date>();

  useEffect(() => {
    if (!live) {
      // Other console pages only need the service health indicator.
      const controller = new AbortController();
      let timer: number;
      async function check() {
        try {
          const response = await fetch("/health", {
            signal: controller.signal,
            cache: "no-store",
          });
          if (!response.ok) throw new Error(`HTTP ${response.status}`);
          setConnected(true);
          setError("");
        } catch (err) {
          if (!controller.signal.aborted) {
            setConnected(false);
            setError(err instanceof Error ? err.message : "Connection failed");
          }
        } finally {
          if (!controller.signal.aborted)
            timer = window.setTimeout(check, 2500);
        }
      }
      void check();
      return () => {
        controller.abort();
        clearTimeout(timer);
      };
    }

    setConnected(false);
    let sequence = 0;
    let frame = 0;
    let pending: ObservedFlowEvent[] = [];
    const source = new EventSource("/v1/admin/events");

    function resetEvents() {
      pending = [];
      if (frame) window.cancelAnimationFrame(frame);
      frame = 0;
      setEvents([]);
    }

    function updateSnapshot(message: Event) {
      const data = JSON.parse(
        (message as MessageEvent<string>).data,
      ) as AdminSnapshot;
      setSnapshot(data);
      setUpdatedAt(new Date());
      setConnected(true);
      setError("");
    }

    source.onopen = () => {
      resetEvents();
    };
    source.onerror = () => {
      setConnected(false);
      setError("Reconnecting to the live event stream");
    };
    source.addEventListener("snapshot", updateSnapshot);
    source.addEventListener("resync", (message) => {
      resetEvents();
      updateSnapshot(message);
    });
    source.addEventListener("activity", (message) => {
      const event = JSON.parse(
        (message as MessageEvent<string>).data,
      ) as FlowEvent;
      pending.push({ ...event, sequence: ++sequence, observedAt: Date.now() });
      if (pending.length > EVENT_LIMIT) pending.shift();
      if (!frame)
        frame = window.requestAnimationFrame(() => {
          const batch = pending.splice(0).reverse();
          frame = 0;
          setEvents((previous) =>
            [...batch, ...previous].slice(0, EVENT_LIMIT),
          );
        });
    });
    return () => {
      source.close();
      if (frame) window.cancelAnimationFrame(frame);
    };
  }, [live]);

  return { snapshot, events, error, connected, updatedAt };
}
