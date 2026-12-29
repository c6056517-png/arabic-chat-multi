'use strict';

// التنفيذ بالترتيب: بنجرّب المزوّدين اللي ليهم مفتاح، واحد ورا التاني،
// ولو واحد فشل بنكمّل على اللي بعده. لو كلهم فشلوا بنرجّع خطأ عربي واضح
// ومعاه قايمة المحاولات عشان تعرف مين فشل وليه.

const { candidatesFor } = require('../providers');
const keypool = require('./keypool');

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
  attemptTimeoutMs,
}) {
  const candidates = candidatesFor(registry, capability, { attachments });
  // مفتاح بيرد بعد ٤٠ ثانية زي مفتاح بيرمي error: الاتنين بيخلّوا المستخدم قاعد بيتفرج على شاشة واقفة.
  // سقف المحاولة بيخلي الفيلوفر يشتغل بدل ما يستنى المزوّد البطيء.
  const capMs = Number(attemptTimeoutMs) > 0 ? Number(attemptTimeoutMs) : (capability === 'chat' ? 12000 : 0);

  if (candidates.length === 0) {
    // كل المفاتيح في كولداون: لازم نقول للمستخدم الحقيقة ووقت الرجوع، مش «جرّب تاني».
    let soonest = 0;
    try {
      for (const provider of registry || []) {
        if (!provider || !Array.isArray(provider.capabilities) || !provider.capabilities.includes(capability)) continue;
        const keys = keypool.keysWithState(provider);
        for (const item of keys) {
          if (item.coolUntil && (!soonest || item.coolUntil < soonest)) soonest = item.coolUntil;
        }
      }
    } catch (_) {}
    if (soonest && soonest > Date.now()) {
      const when = new Date(soonest).toLocaleTimeString('ar-EG', { hour: '2-digit', minute: '2-digit', timeZone: 'Africa/Cairo' });
      throw new ApiError(429, 'كل المفاتيح وصلت حدها دلوقتي. أقرب مفتاح يرجع حوالي ' + when + '. مش هخمّن رد مكانه.', { attempts: [] });
    }
    throw new ApiError(503, emptyMessage, { attempts: [] });
  }

  const attempts = [];

  for (const provider of candidates) {
    modelCalls += 1;
    // مزوّد بيجرّب أكتر من موديل جواه: إعادة المحاولة برّه بتهدر وقت المستخدم
    // (٧ ثواني لكل محاولة) والموديل التاني هو المحاولة أصلاً.
    const attemptRun = provider.modelFallbacks ? () => run(provider) : () => withRetry(() => run(provider));
    try {
      const result = capMs
        ? await Promise.race([
            attemptRun(),
            new Promise((resolve, reject) => {
              const timer = setTimeout(() => reject(new Error('المزوّد اتأخر أكتر من ' + Math.round(capMs / 1000) + ' ثانية')), capMs);
              if (timer.unref) timer.unref();
            }),
          ])
        : await attemptRun();
      if (typeof provider.keyIndex === 'number') keypool.markResult(provider.id, provider.keyIndex, { ok: true });
      try {
        console.log('[pool] ' + provider.id + ' key=#' + (provider.keyIndex == null ? '-' : provider.keyIndex) + ' ok');
      } catch (_) {}
      attempts.push({ provider: provider.id, key: provider.keyIndex, ok: true });
      return {
        result,
        provider: provider.id,
        providerName: provider.name,
        model: provider.model,
        attempts,
      };
    } catch (error) {
      const status = (error && error.status) || 0;
      if (typeof provider.keyIndex === 'number') keypool.markResult(provider.id, provider.keyIndex, { ok: false, status });
      try {
        console.log('[pool] ' + provider.id + ' key=#' + (provider.keyIndex == null ? '-' : provider.keyIndex) + ' fail status=' + status);
      } catch (_) {}
      attempts.push({
        provider: provider.id,
        key: provider.keyIndex,
        ok: false,
        status,
        error: shortError(error),
      });
    }
  }

  // كل المزوّدين ضربوا 429 → الرسالة تقول الحقيقة في سطر واحد بدل «جرّب تاني».
  const allQuota = attempts.length > 0 && attempts.every((item) => item.status === 429);
  let quotaText = 'المزوّد وصل حده اليومي دلوقتي، فمش هقدر أجاوب قبل ما يتجدد. مش هخمّن رد مكانه.';
  if (allQuota) {
    // سطر واحد قصير: امتى أقرب مفتاح يرجع، بالتوقيت المحلي.
    try {
      const soonest = Math.min(
        ...attempts.map((item) => keypool.nextRecoveryAt(item.provider, [item.key])).filter((time) => time > 0),
      );
      if (Number.isFinite(soonest) && soonest > Date.now()) {
        const when = new Date(soonest).toLocaleTimeString('ar-EG', { hour: '2-digit', minute: '2-digit', timeZone: 'Africa/Cairo' });
        quotaText = 'كل المفاتيح وصلت حدها دلوقتي. أقرب مفتاح يرجع حوالي ' + when + '. مش هخمّن رد مكانه.';
      }
    } catch (_) {}
  }
  const text = allQuota ? quotaText : allFailedMessage;
  throw new ApiError(502, text, { attempts });
}

module.exports = { ApiError, runWithFallback, modelCallCount };
