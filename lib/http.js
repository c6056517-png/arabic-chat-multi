'use strict';

// أدوات HTTP مشتركة: كل نداء بياخد مهلة (timeout) وبيرجّع خطأ واضح لو الخدمة رفضت.

class UpstreamError extends Error {
  constructor(message, status) {
    super(message);
    this.name = 'UpstreamError';
    this.status = status || 0;
  }
}

function withTimeout(ms) {
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), ms);
  return { signal: controller.signal, done: () => clearTimeout(timer) };
}

function describeError(data, status) {
  if (data && typeof data === 'object') {
    if (typeof data.error === 'string') return data.error;
    if (data.error && typeof data.error === 'object') {
      if (typeof data.error.message === 'string') return data.error.message;
      if (Array.isArray(data.error.errors) && data.error.errors[0]) {
        return data.error.errors[0].message || JSON.stringify(data.error.errors[0]);
      }
    }
    if (typeof data.message === 'string') return data.message;
    if (typeof data.detail === 'string') return data.detail;
    if (Array.isArray(data.detail) && data.detail[0] && data.detail[0].msg) {
      return data.detail[0].msg;
    }
  }
  return 'HTTP ' + status;
}

async function readBody(res) {
  const text = await res.text().catch(() => '');
  if (!text) return null;
  try {
    return JSON.parse(text);
  } catch (err) {
    return { raw: text.slice(0, 500) };
  }
}

async function postJson(url, { headers = {}, body, timeoutMs = 45000 } = {}) {
  const guard = withTimeout(timeoutMs);
  try {
    const res = await fetch(url, {
      method: 'POST',
      headers: { 'content-type': 'application/json', ...headers },
      body: JSON.stringify(body),
      signal: guard.signal,
    });
    const data = await readBody(res);
    if (!res.ok) {
      throw new UpstreamError(describeError(data, res.status), res.status);
    }
    return data;
  } catch (err) {
    if (err && err.name === 'AbortError') {
      throw new UpstreamError('الخدمة اتأخرت في الرد', 0);
    }
    throw err;
  } finally {
    guard.done();
  }
}

async function postForm(url, { headers = {}, form, timeoutMs = 60000 } = {}) {
  const guard = withTimeout(timeoutMs);
  try {
    const res = await fetch(url, {
      method: 'POST',
      headers,
      body: form,
      signal: guard.signal,
    });
    const data = await readBody(res);
    if (!res.ok) {
      throw new UpstreamError(describeError(data, res.status), res.status);
    }
    return data;
  } catch (err) {
    if (err && err.name === 'AbortError') {
      throw new UpstreamError('الخدمة اتأخرت في الرد', 0);
    }
    throw err;
  } finally {
    guard.done();
  }
}

// نداء بيرجّع ملف صوت/صورة مش JSON.
async function postBinary(url, { headers = {}, body, timeoutMs = 60000 } = {}) {
  const guard = withTimeout(timeoutMs);
  try {
    const res = await fetch(url, {
      method: 'POST',
      headers,
      body,
      signal: guard.signal,
    });
    if (!res.ok) {
      const data = await readBody(res);
      throw new UpstreamError(describeError(data, res.status), res.status);
    }
    const buffer = Buffer.from(await res.arrayBuffer());
    return {
      mimeType: res.headers.get('content-type') || 'application/octet-stream',
      buffer,
    };
  } catch (err) {
    if (err && err.name === 'AbortError') {
      throw new UpstreamError('الخدمة اتأخرت في الرد', 0);
    }
    throw err;
  } finally {
    guard.done();
  }
}

module.exports = { UpstreamError, postJson, postForm, postBinary };
