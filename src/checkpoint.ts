import { signWorkerPayload } from "./auth.js";
import { config } from "./config.js";
import { deliveryLocKey, DIRTY_SET_KEY } from "./location.js";
import { redis } from "./redis.js";

const FLUSH_INTERVAL_MS = 45_000;
const BATCH_SIZE = 100;

interface CheckpointRecord {
  deliveryId: string;
  riderId: string;
  lat: number;
  lng: number;
  heading: number | null;
  speed: number | null;
  ts: number;
}

let timer: NodeJS.Timeout | null = null;
let isFlushing = false;

async function requeueDirtyIds(ids: string[]): Promise<void> {
  if (ids.length === 0) return;
  try {
    await redis.sadd(DIRTY_SET_KEY, ...ids);
  } catch (err) {
    console.error("[checkpoint] failed to re-queue dirty delivery IDs:", err);
  }
}

export async function flushDirtyCheckpoints(): Promise<void> {
  if (isFlushing) return;
  isFlushing = true;

  let poppedIds: string[] = [];

  try {
    const raw = await redis.spop(DIRTY_SET_KEY, BATCH_SIZE);
    poppedIds = Array.isArray(raw) ? raw : raw ? [raw] : [];
    if (poppedIds.length === 0) return;

    const pipeline = redis.pipeline();
    for (const deliveryId of poppedIds) {
      pipeline.hgetall(deliveryLocKey(deliveryId));
    }

    const results = await pipeline.exec();
    const checkpoints: CheckpointRecord[] = [];

    for (let i = 0; i < poppedIds.length; i++) {
      const deliveryId = poppedIds[i];
      const entry = results?.[i];
      if (!entry || entry[0]) continue;

      const hash = entry[1] as Record<string, string>;
      if (!hash || Object.keys(hash).length === 0) continue;

      const lat = Number(hash.lat);
      const lng = Number(hash.lng);
      const ts = Number(hash.ts);
      if (!Number.isFinite(lat) || !Number.isFinite(lng) || !Number.isFinite(ts)) {
        continue;
      }

      checkpoints.push({
        deliveryId,
        riderId: hash.riderId ?? "",
        lat,
        lng,
        heading: hash.heading !== undefined && hash.heading !== "" ? Number(hash.heading) : null,
        speed: hash.speed !== undefined && hash.speed !== "" ? Number(hash.speed) : null,
        ts,
      });
    }

    if (checkpoints.length === 0) return;

    const body = JSON.stringify({ checkpoints });
    const { timestamp, signature } = signWorkerPayload(body);

    const response = await fetch(
      `${config.MAIN_API_URL}/api/internal/delivery-checkpoints`,
      {
        method: "POST",
        headers: {
          "Content-Type": "application/json",
          "X-Worker-Timestamp": timestamp,
          "X-Worker-Signature": signature,
        },
        body,
      }
    );

    if (!response.ok) {
      throw new Error(
        `Main API rejected checkpoint batch with HTTP ${response.status}`
      );
    }

    console.log(`[checkpoint] flushed ${checkpoints.length} delivery location(s)`);
  } catch (err) {
    console.error("[checkpoint] flush failed, re-queueing batch:", err);
    await requeueDirtyIds(poppedIds);
  } finally {
    isFlushing = false;
  }
}

export function startCheckpointFlusher(): void {
  if (timer) return;
  timer = setInterval(() => {
    void flushDirtyCheckpoints();
  }, FLUSH_INTERVAL_MS);
  timer.unref();
}

export function stopCheckpointFlusher(): void {
  if (!timer) return;
  clearInterval(timer);
  timer = null;
}
