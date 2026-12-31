import cors from "@fastify/cors";
import websocket from "@fastify/websocket";
import Fastify, { type FastifyRequest } from "fastify";
import { type WebSocket } from "ws";
import {
  extractBearerToken,
  verifyJwt,
  verifyWorkerSignature,
  type AuthClaims,
} from "./auth.js";
import {
  startCheckpointFlusher,
  stopCheckpointFlusher,
} from "./checkpoint.js";
import { config } from "./config.js";
import {
  deliveryChannel,
  getDeliveryLocation,
  getRiderLocation,
  locationPayloadSchema,
  processLocationPing,
} from "./location.js";
import {
  clearDeliveryOtpAndLocation,
  otpSyncSchema,
  setDeliveryOtpHash,
  verifyDeliveryOtp,
  verifyOtpSchema,
} from "./otp.js";
import { quitRedis, subscribeToChannel } from "./redis.js";

const WS_PING_INTERVAL_MS = 30_000;

declare module "fastify" {
  interface FastifyRequest {
    rawBody?: string;
  }
}

async function authenticateRequest(
  request: FastifyRequest
): Promise<AuthClaims | null> {
  const token = extractBearerToken(request.headers.authorization);
  if (!token) return null;

  try {
    return await verifyJwt(token);
  } catch {
    return null;
  }
}

async function bootstrap(): Promise<void> {
  const app = Fastify({ logger: true });

  // Preserve exact raw JSON body so HMAC verification matches byte-for-byte.
  app.addContentTypeParser(
    "application/json",
    { parseAs: "string" },
    (req, body, done) => {
      const raw = typeof body === "string" ? body : body.toString("utf8");
      req.rawBody = raw;
      if (!raw) {
        done(null, {});
        return;
      }
      try {
        done(null, JSON.parse(raw));
      } catch (err) {
        done(err as Error, undefined);
      }
    }
  );

  await app.register(cors, {
    origin: (origin, cb) => {
      if (!origin || config.ALLOWED_ORIGINS.length === 0) {
        cb(null, true);
        return;
      }
      cb(null, config.ALLOWED_ORIGINS.includes(origin));
    },
    credentials: true,
  });

  await app.register(websocket);

  const activeSockets = new Set<WebSocket>();

  // 1. Public, DB-free & Redis-free health endpoint for Render & keep-alive cron.
  app.get("/health", async (_request, reply) => {
    return reply.code(200).send({
      ok: true,
      uptime: process.uptime(),
    });
  });

  // 2. Rider GPS ping ingestion (derives riderId from JWT subjectId only).
  app.post("/location", async (request, reply) => {
    const claims = await authenticateRequest(request);
    if (!claims) {
      return reply.code(401).send({ error: "Unauthorized" });
    }
    if (claims.kind !== "rider") {
      return reply.code(403).send({ error: "Forbidden: rider token required" });
    }

    const parsed = locationPayloadSchema.safeParse(request.body);
    if (!parsed.success) {
      return reply.code(400).send({
        error: "Invalid location payload",
        details: parsed.error.flatten().fieldErrors,
      });
    }

    const result = await processLocationPing(claims.subjectId, parsed.data);
    if (result.status === "rate_limited") {
      return reply.code(429).send({ code: "RATE_LIMITED" });
    }
    if (result.status === "dropped") {
      return reply.code(202).send({
        accepted: false,
        reason: result.reason,
      });
    }

    return reply.code(202).send({ accepted: true });
  });

  // 3a. Latest rider location snapshot (manager/admin JWT).
  app.get<{ Params: { riderId: string } }>(
    "/riders/:riderId/location",
    async (request, reply) => {
      const claims = await authenticateRequest(request);
      if (!claims) {
        return reply.code(401).send({ error: "Unauthorized" });
      }
      if (claims.kind !== "manager" && claims.kind !== "admin") {
        return reply
          .code(403)
          .send({ error: "Forbidden: manager or admin token required" });
      }

      const snapshot = await getRiderLocation(request.params.riderId);
      if (!snapshot) {
        return reply.code(404).send({ error: "Rider location not found or expired" });
      }

      return reply.code(200).send(snapshot);
    }
  );

  // 3b. Latest delivery location snapshot (customer/rider/manager/admin JWT).
  app.get<{ Params: { deliveryId: string } }>(
    "/deliveries/:deliveryId/location",
    async (request, reply) => {
      const claims = await authenticateRequest(request);
      if (!claims) {
        return reply.code(401).send({ error: "Unauthorized" });
      }

      const snapshot = await getDeliveryLocation(request.params.deliveryId);
      if (!snapshot) {
        return reply.code(404).send({ error: "Location not found or expired" });
      }

      return reply.code(200).send(snapshot);
    }
  );

  // 4. WebSocket live tracking stream.
  app.get(
    "/ws",
    { websocket: true },
    async (socket: WebSocket, request: FastifyRequest) => {
      const query = request.query as { deliveryId?: string; token?: string };
      const deliveryId = query.deliveryId?.trim();
      const token = query.token?.trim();

      if (!deliveryId || !token) {
        socket.close(1008, "Missing deliveryId or token");
        return;
      }

      try {
        await verifyJwt(token);
      } catch {
        socket.close(1008, "Invalid token");
        return;
      }

      activeSockets.add(socket);

      const channel = deliveryChannel(deliveryId);
      let unsubscribe: (() => Promise<void>) | null = null;
      let closed = false;

      const pingTimer = setInterval(() => {
        if (socket.readyState === socket.OPEN) {
          socket.ping();
        }
      }, WS_PING_INTERVAL_MS);

      const cleanup = async () => {
        if (closed) return;
        closed = true;
        clearInterval(pingTimer);
        activeSockets.delete(socket);
        if (unsubscribe) {
          await unsubscribe();
          unsubscribe = null;
        }
      };

      socket.on("close", () => {
        void cleanup();
      });

      socket.on("error", () => {
        void cleanup();
      });

      try {
        unsubscribe = await subscribeToChannel(channel, (message) => {
          if (socket.readyState === socket.OPEN) {
            socket.send(message);
          }
        });
      } catch (err) {
        request.log.error(err, "Failed to subscribe to delivery channel");
        await cleanup();
        if (socket.readyState === socket.OPEN) {
          socket.close(1011, "Subscription failed");
        }
      }
    }
  );

  // 5. Internal HMAC-signed OTP sync / clear endpoint (never expose to mobile clients).
  app.post("/internal/otp/sync", async (request, reply) => {
    const verification = verifyWorkerSignature({
      rawBody: request.rawBody ?? "",
      timestampHeader: request.headers["x-worker-timestamp"] as string | undefined,
      signatureHeader: request.headers["x-worker-signature"] as string | undefined,
    });

    if (!verification.ok) {
      return reply.code(401).send({ error: verification.reason });
    }

    const parsed = otpSyncSchema.safeParse(request.body);
    if (!parsed.success) {
      return reply.code(400).send({
        error: "Invalid OTP sync payload",
        details: parsed.error.flatten().fieldErrors,
      });
    }

    if (parsed.data.action === "clear") {
      await clearDeliveryOtpAndLocation(parsed.data.deliveryId);
      return reply.code(200).send({ ok: true });
    }

    await setDeliveryOtpHash(parsed.data.deliveryId, parsed.data.otpHash);
    return reply.code(200).send({ ok: true });
  });

  // 6. Rider handover OTP verification with lockout and Postgres fallback.
  // Never logs plaintext otp or returns otpHash.
  app.post("/otp/verify", async (request, reply) => {
    const claims = await authenticateRequest(request);
    if (!claims) {
      return reply.code(401).send({ error: "Unauthorized" });
    }
    if (claims.kind !== "rider") {
      return reply.code(403).send({ error: "Forbidden: rider token required" });
    }

    const parsed = verifyOtpSchema.safeParse(request.body);
    if (!parsed.success) {
      return reply.code(400).send({
        error: "Invalid OTP verification payload",
        details: parsed.error.flatten().fieldErrors,
      });
    }

    const result = await verifyDeliveryOtp(
      parsed.data.deliveryId,
      parsed.data.otp
    );

    switch (result.status) {
      case "VERIFIED":
        return reply.code(200).send({ verified: true });
      case "CACHE_MISS":
        return reply.code(200).send({ status: "CACHE_MISS" });
      case "LOCKED":
        return reply.code(429).send({
          code: "OTP_LOCKED",
          retryAfterSec: result.retryAfterSec,
        });
      case "INVALID":
        return reply.code(400).send({
          code: "INVALID_OTP",
          attemptsRemaining: result.attemptsRemaining,
        });
    }
  });

  startCheckpointFlusher();

  let shuttingDown = false;
  const shutdown = async (signal: string) => {
    if (shuttingDown) return;
    shuttingDown = true;
    app.log.info(`Received ${signal}, shutting down gracefully...`);

    stopCheckpointFlusher();

    for (const socket of activeSockets) {
      try {
        socket.close(1001, "Server shutting down");
      } catch {
        // ignore close errors during shutdown
      }
    }
    activeSockets.clear();

    await app.close();
    await quitRedis();
    process.exit(0);
  };

  process.on("SIGTERM", () => void shutdown("SIGTERM"));
  process.on("SIGINT", () => void shutdown("SIGINT"));

  await app.listen({ port: config.PORT, host: "0.0.0.0" });
}

bootstrap().catch((err) => {
  console.error("Fatal startup error:", err);
  process.exit(1);
});
