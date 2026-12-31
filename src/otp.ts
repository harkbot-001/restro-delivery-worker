import { z } from "zod";
import { deliveryLocKey, DIRTY_SET_KEY } from "./location.js";
import { redis } from "./redis.js";

export const OTP_TTL_SEC = 14_400; // 4 hours
export const OTP_ATTEMPTS_TTL_SEC = 600; // 10 minutes
export const MAX_OTP_ATTEMPTS = 5;

export function otpHashKey(deliveryId: string): string {
  return `delivery:otp:${deliveryId}`;
}

export function otpAttemptsKey(deliveryId: string): string {
  return `delivery:otp:attempts:${deliveryId}`;
}

export const otpSyncSchema = z.discriminatedUnion("action", [
  z.object({
    deliveryId: z.string().min(1).max(128),
    action: z.literal("clear"),
  }),
  z.object({
    deliveryId: z.string().min(1).max(128),
    action: z.literal("sync").optional(),
    deliveryOtpHash: z.string().min(16, "deliveryOtpHash must be a valid scrypt hash"),
  }),
]);

export type OtpSyncInput = z.infer<typeof otpSyncSchema>;

export const otpGuardSchema = z.object({
  deliveryId: z.string().min(1).max(128),
  action: z.enum(["check", "fail"]).default("check"),
});

export type OtpGuardInput = z.infer<typeof otpGuardSchema>;

export async function syncOtpHash(
  deliveryId: string,
  deliveryOtpHash: string
): Promise<void> {
  const pipeline = redis.pipeline();
  pipeline.set(otpHashKey(deliveryId), deliveryOtpHash, "EX", OTP_TTL_SEC);
  pipeline.del(otpAttemptsKey(deliveryId));
  await pipeline.exec();
}

export async function clearDeliveryCache(deliveryId: string): Promise<void> {
  const pipeline = redis.pipeline();
  pipeline.del(
    otpHashKey(deliveryId),
    otpAttemptsKey(deliveryId),
    deliveryLocKey(deliveryId)
  );
  pipeline.srem(DIRTY_SET_KEY, deliveryId);
  await pipeline.exec();
}

export type OtpGuardResult =
  | {
      locked: true;
      attempts: number;
      retryAfterSec: number;
    }
  | {
      locked: false;
      attempts: number;
      cachedHashPresent: boolean;
      fallbackAllowed: true;
      degraded?: boolean;
    };

/**
 * Checks or increments the failed OTP attempt counter.
 * Fails open (fallbackAllowed: true) if Redis is empty or unavailable so
 * restro-POS can always verify directly against Postgres deliveryOtpHash.
 */
export async function checkOrRecordOtpGuard(
  deliveryId: string,
  action: "check" | "fail"
): Promise<OtpGuardResult> {
  try {
    const attemptsKey = otpAttemptsKey(deliveryId);
    const hashKey = otpHashKey(deliveryId);

    if (action === "fail") {
      const count = await redis.incr(attemptsKey);
      let ttl = await redis.ttl(attemptsKey);
      if (count === 1 || ttl < 0) {
        await redis.expire(attemptsKey, OTP_ATTEMPTS_TTL_SEC);
        ttl = OTP_ATTEMPTS_TTL_SEC;
      }

      if (count >= MAX_OTP_ATTEMPTS) {
        return {
          locked: true,
          attempts: count,
          retryAfterSec: ttl > 0 ? ttl : OTP_ATTEMPTS_TTL_SEC,
        };
      }

      const exists = await redis.exists(hashKey);
      return {
        locked: false,
        attempts: count,
        cachedHashPresent: exists === 1,
        fallbackAllowed: true,
      };
    }

    const [rawAttempts, ttl, exists] = await Promise.all([
      redis.get(attemptsKey),
      redis.ttl(attemptsKey),
      redis.exists(hashKey),
    ]);

    const attempts = rawAttempts ? Number(rawAttempts) : 0;
    if (Number.isFinite(attempts) && attempts >= MAX_OTP_ATTEMPTS) {
      return {
        locked: true,
        attempts,
        retryAfterSec: ttl > 0 ? ttl : OTP_ATTEMPTS_TTL_SEC,
      };
    }

    return {
      locked: false,
      attempts: Number.isFinite(attempts) ? attempts : 0,
      cachedHashPresent: exists === 1,
      fallbackAllowed: true,
    };
  } catch (err) {
    console.error("[otp:guard] Redis unavailable, failing open to Postgres:", err);
    return {
      locked: false,
      attempts: 0,
      cachedHashPresent: false,
      fallbackAllowed: true,
      degraded: true,
    };
  }
}
