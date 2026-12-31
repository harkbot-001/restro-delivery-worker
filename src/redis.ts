import { Redis, type RedisOptions } from "ioredis";
import { config } from "./config.js";

const baseOptions: RedisOptions = {
  maxRetriesPerRequest: 3,
  enableReadyCheck: true,
  retryStrategy(times) {
    return Math.min(times * 200, 5_000);
  },
};

export const redis = new Redis(config.REDIS_URL, baseOptions);
export const redisSub = new Redis(config.REDIS_URL, {
  ...baseOptions,
  maxRetriesPerRequest: null,
});

redis.on("error", (err) => {
  console.error("[redis:main] error:", err.message);
});

redisSub.on("error", (err) => {
  console.error("[redis:sub] error:", err.message);
});

type MessageListener = (message: string) => void;

const channelListeners = new Map<string, Set<MessageListener>>();

redisSub.on("message", (channel, message) => {
  const listeners = channelListeners.get(channel);
  if (!listeners || listeners.size === 0) return;
  for (const listener of listeners) {
    try {
      listener(message);
    } catch (err) {
      console.error(`[redis:sub] listener error on ${channel}:`, err);
    }
  }
});

/**
 * Reference-counted Pub/Sub subscription so multiple WebSocket clients
 * watching the same delivery share a single Redis subscription.
 */
export async function subscribeToChannel(
  channel: string,
  listener: MessageListener
): Promise<() => Promise<void>> {
  let listeners = channelListeners.get(channel);
  const isFirst = !listeners || listeners.size === 0;

  if (!listeners) {
    listeners = new Set();
    channelListeners.set(channel, listeners);
  }
  listeners.add(listener);

  if (isFirst) {
    await redisSub.subscribe(channel);
  }

  let unsubscribed = false;
  return async () => {
    if (unsubscribed) return;
    unsubscribed = true;

    const current = channelListeners.get(channel);
    if (!current) return;

    current.delete(listener);
    if (current.size === 0) {
      channelListeners.delete(channel);
      try {
        await redisSub.unsubscribe(channel);
      } catch (err) {
        console.error(`[redis:sub] unsubscribe error on ${channel}:`, err);
      }
    }
  };
}

export async function quitRedis(): Promise<void> {
  await Promise.allSettled([redis.quit(), redisSub.quit()]);
}
