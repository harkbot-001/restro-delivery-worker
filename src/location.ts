import { z } from "zod";
import { redis } from "./redis.js";

export const RIDER_LOC_TTL_SEC = 300; // 5 minutes (auto-marks rider offline if pings stop)
export const DELIVERY_LOC_TTL_SEC = 14_400; // 4 hours
export const RATE_LIMIT_PX_MS = 2_000; // max 1 ping per 2s per rider
export const MAX_FUTURE_DRIFT_MS = 60_000; // reject timestamps > 60s in future
export const MAX_ACCURACY_METERS = 100;
export const MAX_IMPLIED_SPEED_KMH = 120;
export const DIRTY_SET_KEY = "delivery:dirty";

export const locationPayloadSchema = z.object({
  deliveryId: z.string().trim().min(1).max(128),
  lat: z.number().finite().min(-90).max(90),
  lng: z.number().finite().min(-180).max(180),
  heading: z.number().finite().min(0).max(360).optional(),
  speed: z.number().finite().min(0).optional(), // m/s
  accuracy: z.number().finite().min(0).optional(), // meters
  ts: z
    .number()
    .int()
    .positive()
    .refine((val) => val <= Date.now() + MAX_FUTURE_DRIFT_MS, {
      message: "ts must not be more than 60s in the future",
    }),
});

export type LocationInput = z.infer<typeof locationPayloadSchema>;

export interface DeliveryLocation {
  deliveryId: string;
  riderId: string;
  lat: number;
  lng: number;
  heading: number | null;
  speed: number | null;
  accuracy: number | null;
  ts: number;
}

export interface RiderLocation {
  riderId: string;
  deliveryId: string;
  lat: number;
  lng: number;
  heading: number | null;
  speed: number | null;
  accuracy: number | null;
  ts: number;
}

export type ProcessLocationResult =
  | { status: "accepted" }
  | { status: "rate_limited" }
  | {
      status: "dropped";
      reason: "LOW_ACCURACY" | "STALE_PING" | "IMPOSSIBLE_SPEED";
    };

export function riderLocKey(riderId: string): string {
  return `rider:loc:${riderId}`;
}

export function deliveryLocKey(deliveryId: string): string {
  return `delivery:loc:${deliveryId}`;
}

export function deliveryChannel(deliveryId: string): string {
  return `channel:delivery:${deliveryId}`;
}

function riderRateLimitKey(riderId: string): string {
  return `rider:ratelimit:${riderId}`;
}

/**
 * Great-circle distance between two coordinates in kilometers.
 */
function haversineDistanceKm(
  lat1: number,
  lng1: number,
  lat2: number,
  lng2: number
): number {
  const toRad = (deg: number) => (deg * Math.PI) / 180;
  const R = 6371;
  const dLat = toRad(lat2 - lat1);
  const dLng = toRad(lng2 - lng1);
  const a =
    Math.sin(dLat / 2) * Math.sin(dLat / 2) +
    Math.cos(toRad(lat1)) *
      Math.cos(toRad(lat2)) *
      Math.sin(dLng / 2) *
      Math.sin(dLng / 2);
  const c = 2 * Math.atan2(Math.sqrt(a), Math.sqrt(1 - a));
  return R * c;
}

function parseOptionalNumber(raw?: string): number | null {
  if (raw === undefined || raw === "") return null;
  const num = Number(raw);
  return Number.isFinite(num) ? num : null;
}

export async function processLocationPing(
  riderId: string,
  input: LocationInput
): Promise<ProcessLocationResult> {
  // 1. Rate limit: SET rider:ratelimit:{riderId} 1 PX 2000 NX
  const acquired = await redis.set(
    riderRateLimitKey(riderId),
    "1",
    "PX",
    RATE_LIMIT_PX_MS,
    "NX"
  );
  if (acquired !== "OK") {
    return { status: "rate_limited" };
  }

  // 2. Poor GPS fix
  if (input.accuracy !== undefined && input.accuracy > MAX_ACCURACY_METERS) {
    return { status: "dropped", reason: "LOW_ACCURACY" };
  }

  // 3. Stale timestamp & 4. Impossible jump check against previous point
  const dKey = deliveryLocKey(input.deliveryId);
  const prev = await redis.hgetall(dKey);
  if (prev && prev.ts !== undefined && prev.ts !== "") {
    const prevTs = Number(prev.ts);
    if (Number.isFinite(prevTs)) {
      if (input.ts <= prevTs) {
        return { status: "dropped", reason: "STALE_PING" };
      }

      const prevLat = Number(prev.lat);
      const prevLng = Number(prev.lng);
      if (Number.isFinite(prevLat) && Number.isFinite(prevLng)) {
        const distanceKm = haversineDistanceKm(
          prevLat,
          prevLng,
          input.lat,
          input.lng
        );
        const elapsedHours = (input.ts - prevTs) / 3_600_000;
        if (elapsedHours > 0 && distanceKm / elapsedHours > MAX_IMPLIED_SPEED_KMH) {
          return { status: "dropped", reason: "IMPOSSIBLE_SPEED" };
        }
      }
    }
  }

  const headingStr = input.heading !== undefined ? String(input.heading) : "";
  const speedStr = input.speed !== undefined ? String(input.speed) : "";
  const accuracyStr = input.accuracy !== undefined ? String(input.accuracy) : "";
  const tsStr = String(input.ts);

  const broadcastFrame = {
    deliveryId: input.deliveryId,
    riderId,
    lat: input.lat,
    lng: input.lng,
    heading: input.heading ?? null,
    speed: input.speed ?? null,
    ts: input.ts,
  };

  const rKey = riderLocKey(riderId);
  const channel = deliveryChannel(input.deliveryId);

  const pipeline = redis.pipeline();
  pipeline.hset(rKey, {
    lat: String(input.lat),
    lng: String(input.lng),
    heading: headingStr,
    speed: speedStr,
    accuracy: accuracyStr,
    ts: tsStr,
    deliveryId: input.deliveryId,
  });
  pipeline.expire(rKey, RIDER_LOC_TTL_SEC);

  pipeline.hset(dKey, {
    lat: String(input.lat),
    lng: String(input.lng),
    heading: headingStr,
    speed: speedStr,
    accuracy: accuracyStr,
    ts: tsStr,
    riderId,
  });
  pipeline.expire(dKey, DELIVERY_LOC_TTL_SEC);

  pipeline.sadd(DIRTY_SET_KEY, input.deliveryId);
  pipeline.publish(channel, JSON.stringify(broadcastFrame));
  await pipeline.exec();

  return { status: "accepted" };
}

export async function getRiderLocation(
  riderId: string
): Promise<RiderLocation | null> {
  const raw = await redis.hgetall(riderLocKey(riderId));
  if (!raw || Object.keys(raw).length === 0) {
    return null;
  }

  const lat = Number(raw.lat);
  const lng = Number(raw.lng);
  const ts = Number(raw.ts);
  if (!Number.isFinite(lat) || !Number.isFinite(lng) || !Number.isFinite(ts)) {
    return null;
  }

  return {
    riderId,
    deliveryId: raw.deliveryId ?? "",
    lat,
    lng,
    heading: parseOptionalNumber(raw.heading),
    speed: parseOptionalNumber(raw.speed),
    accuracy: parseOptionalNumber(raw.accuracy),
    ts,
  };
}

export async function getDeliveryLocation(
  deliveryId: string
): Promise<DeliveryLocation | null> {
  const raw = await redis.hgetall(deliveryLocKey(deliveryId));
  if (!raw || Object.keys(raw).length === 0) {
    return null;
  }

  const lat = Number(raw.lat);
  const lng = Number(raw.lng);
  const ts = Number(raw.ts);
  if (!Number.isFinite(lat) || !Number.isFinite(lng) || !Number.isFinite(ts)) {
    return null;
  }

  return {
    deliveryId,
    riderId: raw.riderId ?? "",
    lat,
    lng,
    heading: parseOptionalNumber(raw.heading),
    speed: parseOptionalNumber(raw.speed),
    accuracy: parseOptionalNumber(raw.accuracy),
    ts,
  };
}

export async function clearDeliveryLocation(deliveryId: string): Promise<void> {
  const pipeline = redis.pipeline();
  pipeline.del(deliveryLocKey(deliveryId));
  pipeline.srem(DIRTY_SET_KEY, deliveryId);
  await pipeline.exec();
}
