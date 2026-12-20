import type { Logger } from 'pino';
import type { AppConfig } from '../config.js';
import { buildResendEmailProvider } from './email.js';
import { buildWebhookHandler } from './webhook.js';
import { runDelivery } from './delivery.js';
import type { EmailProvider } from './providers.js';
import type { HandlerContext, HandlerRegistry, NotificationHandler } from '../worker/handlers.js';

/**
 * Provider-agnostic handler contract, restated for implementers: a handler
 * either succeeds, throws InvalidJobError (permanent — poisoned on the first
 * attempt, never retried), or throws any other error (transient — BullMQ
 * retries with capped exponential backoff). runDelivery enforces the
 * ProviderFailure half of this automatically.
 */
export type RegistryBuildResult = {
  registry: HandlerRegistry;
  /** Non-fatal config gaps surfaced at startup (e.g. email disabled). */
  warnings: string[];
};

export function buildHandlerRegistry(deps: {
  config: AppConfig;
  // Tests replace only the HTTP boundary. The real worker uses fetch.
  emailHttp?: { fetch(url: string, init: RequestInit): Promise<Response> };
  logger: Logger;
}): RegistryBuildResult {
  const registry: HandlerRegistry = {};
  const warnings: string[] = [];

  if (deps.config.resendApiKey && deps.config.emailFrom) {
    const emailProvider: EmailProvider = buildResendEmailProvider({
      apiKey: deps.config.resendApiKey,
      httpClient: deps.emailHttp,
      from: deps.config.emailFrom,
    });
    const emailHandler: NotificationHandler = async (payload, ctx: HandlerContext) => {
      const p = payload as { to: string; subject: string; body: string };
      // Automatic retries share the BullMQ dispatch ID. A manual retry gets a new ID.
      await runDelivery(() =>
        emailProvider.send({ from: deps.config.emailFrom as string, ...p, deliveryKey: ctx.jobId }),
      );
      ctx.logger.info({ channel: 'email' }, 'email dispatched to provider');
    };
    registry.email = emailHandler;
  } else {
    // Deliberately no silent no-op email handler: unregistered types are
    // poisoned visibly by the processor, so a misconfigured deployment
    // fails loudly instead of pretending to deliver.
    warnings.push('email handler disabled: RESEND_API_KEY and EMAIL_FROM must both be set');
  }

  const deliverWebhook = buildWebhookHandler({
    httpClient: { fetch: (url, init) => fetch(url, init) },
    timeoutMs: deps.config.webhookTimeoutMs,
    logger: deps.logger,
  });

  registry.webhook = deliverWebhook;
  return { registry, warnings };
}
