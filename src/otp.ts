import { scryptSync, timingSafeEqual } from "node:crypto";
import { z } from "zod";
import { clearDeliveryLocation, deliveryLocKey, DIRTY_SET_KEY } from "./location.js";
import { redis } from "./redis.js";

export const OTP_MAX_ATTEMPTS = 5;
export const OTP_LOCK_TTL_SEC = 600; // 10m lockout window
export const OTP_CACHE_TTL_SEC = 14_400; // 4h
const SCRYPT_KEY_LENGTH = 64;

export function otpHashKey(deliveryId: string): string {
  return `delivery:otp:${deliveryId}`;
}

export function otpAttemptsKey(deliveryId: string): string {
  return `delivery:otp:attempts:${deliveryId}`;
}

/**
 * Constant-time verify a secret against a stored `scrypt$<saltHex>$<derivedHex>` value.
 * Matches `src/lib/scrypt.ts` in `harkbot-001/restro-POS`.
 */
export function verifyScrypt(secret: string, stored: string): boolean {
  const [scheme, saltHex, hashHex] = stored.split("$");
  if (scheme !== "scrypt" || !saltHex || !hashHex) {
    return false;
  }
  const expected = Buffer.from(hashHex, "hex");
  if (expected.length === 0) {
    return false;
  }
  const salt = Buffer.from(saltHex, "hex");
  if (salt.length === 0) {
    return false;
  }
  const derived = scryptSync(secret, salt, SCRYPT_KEY_LENGTH);
  return (
    derived.length === expected.length && timingSafeEqual(derived, expected)
  );
}

export const otpSyncSchema = z.discriminatedUnion("action", [
  z.object({
    deliveryId: z.string().trim().min(1).max(128),
    action: z.literal("set"),
    otpHash: z
      .string()
      .min(1)
      .refine((val) => val.startsWith("scrypt$"), {
        message: "otpHash must use scrypt$<saltHex>$<derivedHex> format",
      }),
  }),
  z.object({
    deliveryId: z.string().trim().min(1).max(128),
    action: z.literal("clear"),
  }),
]);

export const verifyOtpSchema = z.object({
  deliveryId: z.string().trim().min(1).max(128),
  otp: z.string().regex(/^\d{4}$/, "otp must be a 4-digit string"),
});

export async function setDeliveryOtpHash(
  deliveryId: string,
  otpHash: string
): Promise<void> {
  const pipeline = redis.pipeline();
  pipeline.set(otpHashKey(deliveryId), otpHash, "EX", OTP_CACHE_TTL_SEC);
  pipeline.del(otpAttemptsKey(deliveryId));
  await pipeline.exec();
}

export async function clearDeliveryOtpAndLocation(
  deliveryId: string
): Promise<void> {
  const pipeline = redis.pipeline();
  pipeline.del(otpHashKey(deliveryId), otpAttemptsKey(deliveryId));
  await pipeline.exec();
  await clearDeliveryLocation(deliveryId);
}

export type VerifyOtpResult =
  | { status: "VERIFIED" }
  | { status: "CACHE_MISS" }
  | { status: "LOCKED"; retryAfterSec: number }
  | { status: "INVALID"; attemptsRemaining: number };

/**
 * Verifies a rider-submitted 4-digit handover OTP against the cached scrypt hash.
 * Never logs plaintext OTPs or exposes otpHash.
 * Fails open with `{ status: "CACHE_MISS" }` if Redis is empty or unavailable so
 * restro-POS can fall back to Postgres `deliveryOtpHash`.
 */
export async function verifyDeliveryOtp(
  deliveryId: string,
  otp: string
): Promise<VerifyOtpResult> {
  const aKey = otpAttemptsKey(deliveryId);
  const hKey = otpHashKey(deliveryId);

  let attempts = 0;
  try {
    attempts = Number((await redis.get(aKey)) ?? 0);
    if (Number.isFinite(attempts) && attempts >= OTP_MAX_ATTEMPTS) {
      const ttl = await redis.ttl(aKey);
      return { status: "LOCKED", retryAfterSec: Math.max(ttl, 1) };
    }
  } catch (err) {
    console.error("[otp:verify] Redis unavailable on lockout check:", (err as Error).message);
    return { status: "CACHE_MISS" };
  }

  let otpHash: string | null = null;
  try {
    otpHash = await redis.get(hKey);
  } catch (err) {
    console.error("[otp:verify] Redis unavailable on hash lookup:", (err as Error).message);
    return { status: "CACHE_MISS" };
  }

  if (otpHash === null) {
    return { status: "CACHE_MISS" };
  }

  if (!verifyScrypt(otp, otpHash)) {
    const count = await redis.incr(aKey);
    if (count === 1 || count >= OTP_MAX_ATTEMPTS) {
      await redis.expire(aKey, OTP_LOCK_TTL_SEC);
    }

    if (count >= OTP_MAX_ATTEMPTS) {
      return { status: "LOCKED", retryAfterSec: OTP_LOCK_TTL_SEC };
    }

    return {
      status: "INVALID",
      attemptsRemaining: OTP_MAX_ATTEMPTS - count,
    };
  }

  const pipeline = redis.pipeline();
  pipeline.del(hKey, aKey, deliveryLocKey(deliveryId));
  pipeline.srem(DIRTY_SET_KEY, deliveryId);
  await pipeline.exec();

  return { status: "VERIFIED" };
}
