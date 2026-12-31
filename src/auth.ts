import crypto from "node:crypto";
import { jwtVerify, type JWTPayload } from "jose";
import { config } from "./config.js";

export type UserKind = "rider" | "customer" | "manager" | "admin";

export interface AuthClaims {
  subjectId: string;
  kind: UserKind;
  payload: JWTPayload;
}

const secretKey = new TextEncoder().encode(config.AUTH_SECRET);
const REPLAY_WINDOW_SEC = 60;

const ALLOWED_KINDS = new Set<UserKind>(["rider", "customer", "manager", "admin"]);

export async function verifyJwt(token: string): Promise<AuthClaims> {
  const { payload } = await jwtVerify(token, secretKey);

  const rawKind = payload.kind;
  if (typeof rawKind !== "string" || !ALLOWED_KINDS.has(rawKind as UserKind)) {
    throw new Error("Invalid or missing token kind claim");
  }

  // Prefer subjectId per restro-POS JWT contract, with safe fallbacks.
  const subjectId =
    typeof payload.subjectId === "string" && payload.subjectId.length > 0
      ? payload.subjectId
      : typeof payload.sub === "string" && payload.sub.length > 0
        ? payload.sub
        : typeof payload.userId === "string" && payload.userId.length > 0
          ? payload.userId
          : typeof payload.riderId === "string" && payload.riderId.length > 0
            ? payload.riderId
            : typeof payload.id === "string" && payload.id.length > 0
              ? payload.id
              : "";

  if (!subjectId) {
    throw new Error("Invalid or missing token subjectId claim");
  }

  return {
    subjectId,
    kind: rawKind as UserKind,
    payload,
  };
}

export function extractBearerToken(authorization?: string): string | null {
  if (!authorization) return null;
  const match = /^Bearer\s+(.+)$/i.exec(authorization.trim());
  return match ? match[1].trim() : null;
}

export function signWorkerPayload(rawBody: string, timestampSec?: number): {
  timestamp: string;
  signature: string;
} {
  const timestamp = String(timestampSec ?? Math.floor(Date.now() / 1000));
  const signature = crypto
    .createHmac("sha256", config.WORKER_SHARED_SECRET)
    .update(`${timestamp}.${rawBody}`)
    .digest("hex");

  return { timestamp, signature };
}

export function verifyWorkerSignature(params: {
  rawBody: string;
  timestampHeader?: string;
  signatureHeader?: string;
}): { ok: true } | { ok: false; reason: string } {
  const { rawBody, timestampHeader, signatureHeader } = params;

  if (!timestampHeader || !signatureHeader) {
    return { ok: false, reason: "Missing HMAC headers" };
  }

  const timestampSec = Number(timestampHeader);
  if (!Number.isFinite(timestampSec)) {
    return { ok: false, reason: "Invalid X-Worker-Timestamp" };
  }

  const nowSec = Math.floor(Date.now() / 1000);
  if (Math.abs(nowSec - timestampSec) > REPLAY_WINDOW_SEC) {
    return { ok: false, reason: "Timestamp outside 60s replay window" };
  }

  const providedHex = signatureHeader.trim().replace(/^sha256=/i, "");
  if (!/^[a-f0-9]{64}$/i.test(providedHex)) {
    return { ok: false, reason: "Malformed X-Worker-Signature" };
  }

  const expectedHex = signWorkerPayload(rawBody, timestampSec).signature;
  const providedBuf = Buffer.from(providedHex, "hex");
  const expectedBuf = Buffer.from(expectedHex, "hex");

  if (
    providedBuf.length !== expectedBuf.length ||
    !crypto.timingSafeEqual(providedBuf, expectedBuf)
  ) {
    return { ok: false, reason: "Invalid HMAC signature" };
  }

  return { ok: true };
}
