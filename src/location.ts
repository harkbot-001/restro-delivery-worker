import { z } from "zod";
import { redis } from "./redis.js";

export const RIDER_LOC_TTL_SEC = 300; // 5 minutes
export const DELIVERY_LOC_TTL_SEC = 14_400; // 4 hours
export const RATE_LIMIT_TTL_SEC = 2; // 1 ping per 2s per rider
export const MAX_ACCURACY_METERS = 100;
export const MAX_IMPLIED_SPEED_KMH = 120;
export const DIRTY_SET_KEY = "delivery:dirty";

export const locationPayloadSchema = z.object({
  deliveryId: z.string().min(1).max(128),
  lat: z.number().finite().min(-90).max(90),
  lng: z.number().finite().min(-180).max(180),
  heading: z.number().finite().min(0).max(360).optional(),
  speed: z.number().finite().min(0).optional(),
  accuracy: z.number().finite().min(0).optional(),
  ts: z.number().int().positive(),
});

export type LocationInput = z.infer<typeof locationPayloadSchema>;

export interface StoredLocation {
  deliveryId: string;
  riderId: string;
  lat: number;
  lng: number;
  heading: number | null;
  speed: number | null;
  ts: number;
}

export type ProcessLocationResult =
  | { status: "accepted"; location: StoredLocation }
  | {
      status: "dropped";
      reason:
        | "low_accuracy"
        | "rate_limited"
        | "stale_timestamp"
        | "excessive_speed";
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

function normalizeTimestampMs(ts: number): number {
  // Normalize 10-digit epoch seconds to milliseconds when needed.
  return ts < 1_000_000_000_000 ? ts * 1000 : ts;
}

export async function processLocationPing(
  riderId: string,
  input: LocationInput
): Promise<ProcessLocationResult> {
  if (input.accuracy !== undefined && input.accuracy > MAX_ACCURACY_METERS) {
    return { status: "dropped", reason: "low_accuracy" };
  }

  // Enforce max 1 ping per 2s per riderId.
  const acquired = await redis.set(
    riderRateLimitKey(riderId),
    "1",
    "EX",
    RATE_LIMIT_TTL_SEC,
    "NX"
  );
  if (acquired !== "OK") {
    return { status: "dropped", reason: "rate_limited" };
  }

  const dKey = deliveryLocKey(input.deliveryId);
  const prev = await redis.hmget(dKey, "lat", "lng", "ts");
  const prevLat = prev[0] !== null ? Number(prev[0]) : NaN;
  const prevLng = prev[1] !== null ? Number(prev[1]) : NaN;
  const prevTs = prev[2] !== null ? Number(prev[2]) : NaN;

  if (Number.isFinite(prevTs)) {
    if (input.ts <= prevTs) {
      return { status: "dropped", reason: "stale_timestamp" };
    }

    if (Number.isFinite(prevLat) && Number.isFinite(prevLng)) {
      const distanceKm = haversineDistanceKm(prevLat, prevLng, input.lat, input.lng);
      const deltaHours =
        (normalizeTimestampMs(input.ts) - normalizeTimestampMs(prevTs)) / 3_600_000;

      if (deltaHours > 0) {
        const impliedSpeedKmh = distanceKm / deltaHours;
        if (impliedSpeedKmh > MAX_IMPLIED_SPEED_KMH) {
          return { status: "dropped", reason: "excessive_speed" };
        }
      }
    }
  }

  const headingStr = input.heading !== undefined ? String(input.heading) : "";
  const speedStr = input.speed !== undefined ? String(input.speed) : "";
  const tsStr = String(input.ts);

  const location: StoredLocation = {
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
    ts: tsStr,
  });
  pipeline.expire(rKey, RIDER_LOC_TTL_SEC);

  pipeline.hset(dKey, {
    lat: String(input.lat),
    lng: String(input.lng),
    heading: headingStr,
    speed: speedStr,
    ts: tsStr,
    riderId,
  });
  pipeline.expire(dKey, DELIVERY_LOC_TTL_SEC);

  pipeline.sadd(DIRTY_SET_KEY, input.deliveryId);
  pipeline.expire(DIRTY_SET_KEY, DELIVERY_LOC_TTL_SEC);

  pipeline.publish(channel, JSON.stringify(location));
  await pipeline.exec();

  return { status: "accepted", location };
}

export async function getDeliveryLocation(
  deliveryId: string
): Promise<StoredLocation | null> {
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
    heading: raw.heading !== undefined && raw.heading !== "" ? Number(raw.heading) : null,
    speed: raw.speed !== undefined && raw.speed !== "" ? Number(raw.speed) : null,
    ts,
  };
}
