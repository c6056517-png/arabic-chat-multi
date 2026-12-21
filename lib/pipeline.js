'use strict';

// التنفيذ بالترتيب: بنجرّب المزوّدين اللي ليهم مفتاح، واحد ورا التاني،
// ولو واحد فشل بنكمّل على اللي بعده. لو كلهم فشلوا بنرجّع خطأ عربي واضح
// ومعاه قايمة المحاولات عشان تعرف مين فشل وليه.

const { candidatesFor } = require('../providers');

class ApiError extends Error {
  constructor(status, message, extra = {}) {
    super(message);
    this.name = 'ApiError';
    this.status = status;
    this.extra = extra;
  }
}

function shortError(error) {
  const message = (error && error.message) || 'خطأ غير معروف';
  return String(message).slice(0, 300);
}

async function runWithFallback({
  registry,
  capability,
  attachments = [],
  run,
  emptyMessage,
  allFailedMessage,
}) {
  const candidates = candidatesFor(registry, capability, { attachments });

  if (candidates.length === 0) {
    throw new ApiError(503, emptyMessage, { attempts: [] });
  }

  const attempts = [];

  for (const provider of candidates) {
    try {
      const result = await run(provider);
      attempts.push({ provider: provider.id, ok: true });
      return {
        result,
        provider: provider.id,
        providerName: provider.name,
        model: provider.model,
        attempts,
      };
    } catch (error) {
      attempts.push({
        provider: provider.id,
        ok: false,
        status: (error && error.status) || 0,
        error: shortError(error),
      });
    }
  }

  throw new ApiError(502, allFailedMessage, { attempts });
}

module.exports = { ApiError, runWithFallback };
