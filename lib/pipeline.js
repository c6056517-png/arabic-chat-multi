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

// 429 (حد الاستخدام) و503 (المزوّد مشغول) بيحصلوا كتير على الفري تير،
// فبنعيد المحاولة تلقائيًا قبل ما نقول للمستخدم إن الرد فشل.
function wait(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

async function withRetry(fn, delays = [2000, 5000]) {
  let lastError = null;
  for (let attempt = 0; attempt <= delays.length; attempt++) {
    try {
      return await fn();
    } catch (error) {
      lastError = error;
      const status = (error && error.status) || 0;
      // حد يومي خلص: إعادة المحاولة مش هتفرق، وبتضيّع ٧ ثواني من وقت المستخدم.
      const message = String((error && error.message) || '');
      const hardQuota = /exceeded your current quota|daily limit|quota exceeded|billing/i.test(message);
      if (status !== 429 && status !== 503) throw error;
      if (hardQuota) throw error;
      if (attempt === delays.length) break;
      await wait(delays[attempt]);
    }
  }
  throw lastError;
}

function shortError(error) {
  const message = (error && error.message) || 'خطأ غير معروف';
  return String(message).slice(0, 300);
}

// عدّاد نداءات الموديل: بنستخدمه في لوج الطلبات البطيئة عشان نعرف الطلب دخل موديل ولا لأ.
let modelCalls = 0;
function modelCallCount() {
  return modelCalls;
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
    modelCalls += 1;
    // مزوّد بيجرّب أكتر من موديل جواه: إعادة المحاولة برّه بتهدر وقت المستخدم
    // (٧ ثواني لكل محاولة) والموديل التاني هو المحاولة أصلاً.
    const attemptRun = provider.modelFallbacks ? () => run(provider) : () => withRetry(() => run(provider));
    try {
      const result = await attemptRun();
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

  // كل المزوّدين ضربوا 429 → الرسالة تقول الحقيقة في سطر واحد بدل «جرّب تاني».
  const allQuota = attempts.length > 0 && attempts.every((item) => item.status === 429);
  const text = allQuota
    ? 'المزوّد وصل حده اليومي دلوقتي، فمش هقدر أجاوب قبل ما يتجدد. مش هخمّن رد مكانه.'
    : allFailedMessage;
  throw new ApiError(502, text, { attempts });
}

module.exports = { ApiError, runWithFallback, modelCallCount };
