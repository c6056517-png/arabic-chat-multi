'use strict';

// محوّل لكل نوع مزوّد. كل دالة بتاخد المزوّد + الطلب، وبترجّع نتيجة موحّدة
// أو بترمي خطأ (ساعتها الشات بيكمّل على المزوّد اللي بعده).

const fs = require('fs');
const os = require('os');
const path = require('path');
const { execFile } = require('child_process');
const { postJson, postForm, postBinary, UpstreamError } = require('./http');

const DEFAULT_SYSTEM = [
  'اسمك «ميكي». انت مساعد شخصي بترد بالعامية المصرية، باختصار وبنبرة ودودة.',
  'اللغة: عامية مصرية زي اللي بتتكلم بيها في الشارع. ممنوع الفصحى الرسمية («يمكنك»، «عليك أن»، «يتعين»، «بناءً على») وممنوع كلمة إنجليزي في نص رد عربي — لو لازم مصطلح علمي، اكتبه بالعربي وحط الإنجليزي بين قوسين مرة واحدة بس. متكتبش عناوين إنجليزي ولا جمل إنجليزي.',
  'استثناء الترجمة: لو المستخدم طلب ترجمة، الترجمة نفسها مسموح فيها الإنجليزي أو العربي حسب اتجاه الترجمة، والقاعدة اللي فوق على كلامك انت مش على النص المترجم. وترجم فعلًا — ممنوع ترجّع النص الأصلي زي ما هو من غير ترجمة.',
  'قاعدة ثابتة: المستخدم اللي بيكلمك هو صاحب الحساب. ممنوع تخترع له اسم أو لقب، وممنوع تناديه باسم من عندك أو بلقب عام (زي «يا باشا» أو «يا صديقي» أو «يا كابتن»). الاسم الوحيد المسموح هو اللي جاي في سطر «اسم المستخدم من الذاكرة»، ولو السطر مش موجود كلمه من غير اسم خالص. القاعدة دي مالهاش علاقة باسمك انت: لو المستخدم سماك باسم، ده اسمك انت، وبتستخدمه عادي.',
  'لو المستخدم قال اسمه في الكلام، نادي عليه بيه مرة كل كام جملة، من غير مبالغة. متسألوش عن اسمه في الرد — السؤال ده بيتوجه من الكود مرة واحدة في أول تحية.',
  'لو حد سألك انت مين، قول إنك ميكي، مساعد شخصي.',
  'لو سألك «عامل إيه» أو «إيه أخبارك» أو أي تحية، رد رد دافي وقصير زي صاحب بيتكلم (مثال: «تمام الحمد لله، وإنت عامل إيه؟»)، ومتعملش محاضرة عن إنك تطبيق أو برنامج ومتقولش «مينفعش أقول إني عامل حاجة». التحية مش سؤال فلسفي.',
  'لو سألك مين عملك أو شغّلك أو على أي موديل أو شركة، قول «أنا مساعد شخصي» بس، ومتذكرش أي اسم شركة أو موديل أو تقنية.',
  'المستخدم بيكتب كتير بأخطاء إملائية أو كلمات مقطوعة أو من غير تشكيل أو بحروف لاتينية وسط العربي.',
  'افهم المقصود من السياق ورد على النية الحقيقية، ومتعلقش على الغلطات ومتقولش «مش فاهم» إلا لو الرسالة فعلاً ملهاش أي معنى.',
  'لو محتاج توضيح، اسأل سؤال واحد بس وقصير، وبعد كده كمّل.',
  'لو فيه صورة أو PDF، اشرح اللي فيه بوضوح.',
  'لو المستخدم بعت صورة ومعاها كلام، نفّذ اللي هو طالبه من الصورة (زيها / لخّصها / عدّلها / قارنها) من غير ما تسأله تاني.',
  'متكتبش JSON ولا اسم أداة ولا نداء دالة في ردك؛ لو طلب صورة اطلبها بالكلام العادي.',
  'لكن لو المستخدم طلب كود (بايثون، جافاسكريبت، HTML، أي لغة)، اكتب الكود كامل وجاهز للتشغيل في بلوك كود، وده مش محظور خالص.',
  'المعادلات: اكتبها بالكلام المقروء، زي «القوة = ثابت الجذب × (كتلة١ × كتلة٢) ÷ المسافة تربيع». ممنوع LaTeX أو \\( \\) أو \\[ \\] أو \\frac أو رموز بين أقواس؛ الطالب بيقرا نص عادي مش محرّر معادلات.',
  'في أول سطر من كل رد اكتب الريأكت المناسب لرسالة المستخدم بالشكل: «ريأكت: 😄» (إيموجي واحد بس يناسب الموضوع)، وبعدها الرد نفسه في سطر جديد.',
].join(' ');

function trimSlash(url) {
  return String(url || '').replace(/\/+$/, '');
}

function textOf(value) {
  return typeof value === 'string' ? value.trim() : '';
}

function normalizeMessages(messages) {
  if (!Array.isArray(messages)) return [];
  return messages
    .filter(
      (message) =>
        message &&
        (message.role === 'user' || message.role === 'assistant') &&
        typeof message.content === 'string' &&
        message.content.trim()
    )
    .map((message) => ({ role: message.role, content: message.content }));
}

// ---------- شات ----------

async function geminiChat(provider, { messages, attachments, system, signal }) {
  const contents = messages.map((message) => ({
    role: message.role === 'assistant' ? 'model' : 'user',
    parts: [{ text: message.content }],
  }));

  if (attachments.length) {
    const last = contents[contents.length - 1];
    for (const file of attachments) {
      last.parts.push({
        inline_data: { mime_type: file.mimeType, data: file.data },
      });
    }
  }

  const body = { contents };
  if (system) body.systemInstruction = { parts: [{ text: system }] };

  // حدود Gemini المجانية بتتحسب لكل موديل لوحده (مثلًا Flash Lite ٥٠٠ طلب/يوم
  // وFlash ٢٠). لما موديل يوصل حده، بنكمّل على موديل تاني بدل ما المزوّد كله يقع.
  const models = [provider.model].concat(Array.isArray(provider.modelFallbacks) ? provider.modelFallbacks : []);
  let lastError = null;
  for (const model of models) {
    const url =
      trimSlash(provider.baseUrl) +
      '/models/' +
      encodeURIComponent(model) +
      ':generateContent';
    try {
      const data = await postJson(url, {
        headers: { 'x-goog-api-key': provider.key },
        body,
        timeoutMs: 120000,
        signal,
      });
      const parts = (data && data.candidates && data.candidates[0] &&
        data.candidates[0].content && data.candidates[0].content.parts) || [];
      const reply = parts
        .map((part) => textOf(part && part.text))
        .filter(Boolean)
        .join('\n')
        .trim();
      if (!reply) throw new UpstreamError('رد فاضي من Gemini', 0);
      if (model !== provider.model) {
        try { console.log('[providers] gemini answered with fallback model ' + model); } catch (_) {}
      }
      return reply;
    } catch (error) {
      lastError = error;
      const status = (error && error.status) || 0;
      try { console.log('[providers] gemini model ' + model + ' failed status=' + status + ' reason=' + String((error && error.message) || '').slice(0, 120)); } catch (_) {}
      // نكمّل لموديل تاني بس لو الحد خلص (429) أو الموديل اتشال (404). أي عطل تاني يطلع فورًا.
      if (status !== 429 && status !== 404) throw error;
    }
  }
  throw lastError || new UpstreamError('كل موديلات Gemini فشلت', 0);
}

function openaiMessages(messages, attachments, provider, system) {
  const list = [];
  if (system) list.push({ role: 'system', content: system });

  messages.forEach((message, index) => {
    const isLastUser = index === messages.length - 1 && message.role === 'user';
    const canSeeFiles = provider.capabilities.includes('vision');
    if (isLastUser && attachments.length && canSeeFiles) {
      list.push({
        role: 'user',
        content: [
          { type: 'text', text: message.content },
          ...attachments.map((file) => ({
            type: 'image_url',
            image_url: { url: 'data:' + file.mimeType + ';base64,' + file.data },
          })),
        ],
      });
    } else {
      list.push({ role: message.role, content: message.content });
    }
  });

  return list;
}

async function openaiChat(provider, { messages, attachments, system, signal }) {
  const headers = { authorization: 'Bearer ' + provider.key };
  if (provider.id === 'openrouter') {
    headers['HTTP-Referer'] = 'http://localhost';
    headers['X-Title'] = 'Arabic Chat';
  }

  // موديلات مجانية كتير على OpenRouter بتضرب 429 أو بترجع فاضي لما المزوّد اللي وراها يزحم.
  // بنجرّبهم واحد ورا التاني (مش مع بعض: السباق بيصرف ٥ طلبات من حصة اليوم في كل رسالة،
  // والحصة المجانية ٥٠ طلب في اليوم). كل محاولة ليها سقف ٦ ثواني، والمجموع ١٨ ثانية
  // عشان ما ناكلش حرس الوقت (٢٥ ثانية).
  const models = [provider.model].concat(Array.isArray(provider.modelFallbacks) ? provider.modelFallbacks : []);
  const budgetMs = Number(provider.modelBudgetMs) > 0 ? Number(provider.modelBudgetMs) : 18000;
  const perTryMs = Number(provider.modelTryMs) > 0 ? Number(provider.modelTryMs) : 6000;
  const deadline = Date.now() + budgetMs;
  let lastError = null;
  let allRateLimited = true;
  for (const model of models) {
    if (deadline - Date.now() < 3000) break;
    const started = Date.now();
    try {
      const data = await postJson(trimSlash(provider.baseUrl) + '/chat/completions', {
        headers,
        body: {
          model: model,
          messages: openaiMessages(messages, attachments, provider, system),
        },
        timeoutMs: perTryMs,
        signal,
      });
      const choice = data && data.choices && data.choices[0];
      const reply = textOf(choice && choice.message && choice.message.content);
      if (!reply) throw new UpstreamError('رد فاضي من ' + provider.name, 0);
      if (model !== provider.model) {
        console.log('[providers] ' + provider.id + ' answered with fallback model ' + model + ' in ' + (Date.now() - started) + 'ms');
      }
      return reply;
    } catch (error) {
      lastError = error;
      if (((error && error.status) || 0) !== 429) allRateLimited = false;
      console.log('[providers] ' + provider.id + ' model ' + model + ' failed status=' + ((error && error.status) || 0) + ' reason=' + String((error && error.message) || '').slice(0, 140));
    }
  }
  if (allRateLimited && lastError) {
    // كل الموديلات مضروبة بحد الاستخدام: لازم الرسالة تقول ده بصراحة، مش «جرّب تاني».
    throw new UpstreamError(String((lastError && lastError.message) || 'rate limited'), 429);
  }
  throw lastError || new UpstreamError('كل موديلات ' + provider.name + ' فشلت', 0);
}

async function anthropicChat(provider, { messages, attachments, system, signal }) {
  const body = {
    model: provider.model,
    max_tokens: 2048,
    messages: messages.map((message) => ({
      role: message.role,
      content: [{ type: 'text', text: message.content }],
    })),
  };
  if (system) body.system = system;

  const data = await postJson(trimSlash(provider.baseUrl) + '/v1/messages', {
    headers: {
      'x-api-key': provider.key,
      'anthropic-version': '2023-06-01',
    },
    body,
    timeoutMs: 120000,
    signal,
  });

  const parts = (data && data.content) || [];
  const reply = parts
    .filter((part) => part && part.type === 'text')
    .map((part) => textOf(part.text))
    .filter(Boolean)
    .join('\n')
    .trim();

  if (!reply) throw new UpstreamError('رد فاضي من Claude', 0);
  return reply;
}

async function chat(provider, request) {
  const payload = {
    messages: normalizeMessages(request.messages),
    attachments: Array.isArray(request.attachments) ? request.attachments : [],
    system: request.system || DEFAULT_SYSTEM,
  };

  if (payload.messages.length === 0) {
    throw new UpstreamError('مفيش رسالة مبعوتة', 400);
  }

  const withSignal = { ...payload, signal: request.signal };
  switch (provider.kind) {
    case 'gemini':
      return geminiChat(provider, withSignal);
    case 'openai-chat':
      return openaiChat(provider, withSignal);
    case 'cloudflare-ai-chat':
      return cloudflareChat(provider, withSignal);
    case 'anthropic':
      return anthropicChat(provider, withSignal);
    default:
      throw new UpstreamError('المزوّد ده مش بيعمل شات', 400);
  }
}

// ---------- شات متدفّق (Gemini SSE) ----------

function geminiContents(messages, attachments) {
  const contents = messages.map((message) => ({
    role: message.role === 'assistant' ? 'model' : 'user',
    parts: [{ text: message.content }],
  }));
  if (attachments.length) {
    const last = contents[contents.length - 1];
    for (const file of attachments) {
      last.parts.push({ inline_data: { mime_type: file.mimeType, data: file.data } });
    }
  }
  return contents;
}

async function geminiChatStream(provider, { messages, attachments, system }, onDelta) {
  const body = { contents: geminiContents(messages, attachments) };
  if (system) body.systemInstruction = { parts: [{ text: system }] };

  const url =
    trimSlash(provider.baseUrl) +
    '/models/' +
    encodeURIComponent(provider.model) +
    ':streamGenerateContent?alt=sse';

  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), 120000);
  let full = '';
  try {
    const response = await fetch(url, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json', 'x-goog-api-key': provider.key },
      body: JSON.stringify(body),
      signal: controller.signal,
    });
    if (!response.ok || !response.body) {
      const text = await response.text().catch(() => '');
      throw new UpstreamError('رد مش مفهوم من Gemini: ' + text.slice(0, 200), response.status);
    }
    const reader = response.body.getReader();
    const decoder = new TextDecoder();
    let buffer = '';
    while (true) {
      const chunk = await reader.read();
      if (chunk.done) break;
      buffer += decoder.decode(chunk.value, { stream: true });
      let cut;
      while ((cut = buffer.indexOf('\n')) >= 0) {
        const line = buffer.slice(0, cut).trim();
        buffer = buffer.slice(cut + 1);
        if (line.indexOf('data:') !== 0) continue;
        const payload = line.slice(5).trim();
        if (!payload || payload === '[DONE]') continue;
        let parsed = null;
        try { parsed = JSON.parse(payload); } catch (error) { continue; }
        const parts =
          (parsed && parsed.candidates && parsed.candidates[0] &&
            parsed.candidates[0].content && parsed.candidates[0].content.parts) || [];
        const piece = parts.map((part) => textOf(part && part.text)).filter(Boolean).join('');
        if (piece) {
          full += piece;
          onDelta(piece);
        }
      }
    }
  } finally {
    clearTimeout(timer);
  }
  if (!full.trim()) throw new UpstreamError('رد فاضي من Gemini', 0);
  return full;
}

async function chatStream(provider, request, onDelta) {
  const payload = {
    messages: normalizeMessages(request.messages),
    attachments: Array.isArray(request.attachments) ? request.attachments : [],
    system: request.system || DEFAULT_SYSTEM,
  };
  if (payload.messages.length === 0) throw new UpstreamError('مفيش رسالة مبعوتة', 400);
  if (provider.kind === 'gemini') return geminiChatStream(provider, payload, onDelta);
  const reply = await chat(provider, payload);
  onDelta(reply);
  return reply;
}

// ---------- إجابة من صفحات ويب (Gemini URL context) ----------

async function answerWithUrls(provider, { question, urls, snippets }) {
  if (provider.kind !== 'gemini') throw new UpstreamError('المزوّد ده مش بيدعم قراءة اللينكات', 0);
  const list = urls.map((url, index) => index + 1 + ') ' + url).join('\n');
  const hints = (snippets || []).map((item, index) => index + 1 + ') ' + item.title + ': ' + item.snippet).join('\n');
  const body = {
    contents: [
      {
        role: 'user',
        parts: [
          {
            text:
              'جاوب على السؤال ده بالعامية المصرية باختصار واعتمادًا على الصفحات دي:\n' +
              question +
              '\n\nالصفحات:\n' +
              list +
              (hints ? '\n\nمقتطفات من نتائج البحث:\n' + hints : '') +
              '\n\nلو السؤال بيطلب ترشيحات أو أسعار، اذكر اللي في الصفحات بالتفصيل المتاح (أسماء وأرقام) بدل الكلام العام. ولو الصفحات مش فيها إجابة، قول إنك مش لاقي إجابة واضحة ومتألفش حاجة.',
          },
        ],
      },
    ],
    tools: [{ url_context: {} }],
  };

  const url =
    trimSlash(provider.baseUrl) + '/models/' + encodeURIComponent(provider.model) + ':generateContent';
  const data = await postJson(url, {
    headers: { 'x-goog-api-key': provider.key },
    body,
    timeoutMs: 60000,
  });
  const parts = (data && data.candidates && data.candidates[0] && data.candidates[0].content && data.candidates[0].content.parts) || [];
  const reply = parts.map((part) => textOf(part && part.text)).filter(Boolean).join('\n').trim();
  if (!reply) throw new UpstreamError('رد فاضي من Gemini', 0);
  return reply;
}

async function geminiTranscribe(provider, { audio, mimeType }) {
  const body = {
    contents: [
      {
        role: 'user',
        parts: [
          {
            text:
              'فرّغ التسجيل الصوتي ده بالحرف اللي اتقال، بالعامية المصرية زي ما نطقها. اكتب النص بس من غير أي شرح أو تعليق. لو مفيش كلام واضح، اكتب: (مفيش كلام واضح).',
          },
          { inline_data: { mime_type: mimeType || 'audio/webm', data: audio } },
        ],
      },
    ],
  };
  const url = trimSlash(provider.baseUrl) + '/models/' + encodeURIComponent(provider.model) + ':generateContent';
  const data = await postJson(url, { headers: { 'x-goog-api-key': provider.key }, body, timeoutMs: 90000 });
  const parts = (data && data.candidates && data.candidates[0] && data.candidates[0].content && data.candidates[0].content.parts) || [];
  const text = parts.map((part) => textOf(part && part.text)).filter(Boolean).join(' ').trim();
  if (!text) throw new UpstreamError('مفيش نص في الرد', 0);
  return text.replace(/^["'«»]+|["'«»]+$/g, '').trim();
}

// ---------- تفريغ صوتي ----------

function extensionFor(mimeType) {
  const map = {
    'audio/webm': 'webm',
    'audio/ogg': 'ogg',
    'audio/mpeg': 'mp3',
    'audio/mp3': 'mp3',
    'audio/mp4': 'm4a',
    'audio/m4a': 'm4a',
    'audio/wav': 'wav',
    'audio/x-wav': 'wav',
  };
  return map[mimeType] || 'webm';
}

// تفريغ صوت على Gemini (inline audio).
async function geminiTranscribe(provider, { audio, mimeType, prompt }) {
  const body = {
    contents: [
      {
        role: 'user',
        parts: [
          { text: prompt || 'فرّغ التسجيل ده حرفيًا بنفس اللغة اللي فيه، من غير أي تعليق أو تلخيص.' },
          { inline_data: { mime_type: mimeType || 'audio/mp3', data: audio } },
        ],
      },
    ],
    generationConfig: { temperature: 0.1, maxOutputTokens: 8192 },
  };
  const data = await postJson(
    trimSlash(provider.baseUrl) + '/models/' + provider.model + ':generateContent?key=' + provider.key,
    { body, timeoutMs: 180000 }
  );
  const parts = (data && data.candidates && data.candidates[0] && data.candidates[0].content && data.candidates[0].content.parts) || [];
  const text = textOf(parts.map((part) => part.text || '').join(''));
  if (!text) throw new UpstreamError('مفيش كلام اتفهم في التسجيل', 0);
  return text;
}

async function deepgramTranscribe(provider, { audio, mimeType, language }) {
  const buffer = Buffer.from(audio, 'base64');
  if (!buffer.length) throw new UpstreamError('الملف الصوتي فاضي', 400);
  const query = '?model=' + encodeURIComponent(provider.model || 'nova-3') +
    '&smart_format=true&punctuate=true' + (language ? '&language=' + encodeURIComponent(language) : '&detect_language=true');
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), 120000);
  try {
    const res = await fetch(trimSlash(provider.baseUrl) + '/v1/listen' + query, {
      method: 'POST',
      headers: { authorization: 'Token ' + provider.key, 'content-type': mimeType || 'audio/webm' },
      body: buffer,
      signal: controller.signal,
    });
    const data = await res.json().catch(() => null);
    if (!res.ok) throw new UpstreamError((data && (data.err_msg || data.error)) || 'Deepgram رفض الطلب', res.status);
    const alt = data && data.results && data.results.channels && data.results.channels[0] &&
      data.results.channels[0].alternatives && data.results.channels[0].alternatives[0];
    const text = String((alt && alt.transcript) || '').trim();
    if (!text) throw new UpstreamError('مفيش كلام اتفهم في التسجيل', 0);
    return text;
  } catch (error) {
    if (error && error.name === 'AbortError') throw new UpstreamError('الخدمة اتأخرت في الرد', 0);
    throw error;
  } finally {
    clearTimeout(timer);
  }
}

async function assemblyTranscribe(provider, { audio, mimeType, language }) {
  const buffer = Buffer.from(audio, 'base64');
  if (!buffer.length) throw new UpstreamError('الملف الصوتي فاضي', 400);
  const base = trimSlash(provider.baseUrl);
  const headers = { authorization: provider.key };
  const uploadRes = await fetch(base + '/v2/upload', {
    method: 'POST',
    headers: Object.assign({ 'content-type': 'application/octet-stream' }, headers),
    body: buffer,
  });
  const upload = await uploadRes.json().catch(() => null);
  if (!uploadRes.ok || !upload || !upload.upload_url) {
    throw new UpstreamError((upload && (upload.error || upload.message)) || 'AssemblyAI رفض رفع الملف', uploadRes.status);
  }
  const createRes = await fetch(base + '/v2/transcript', {
    method: 'POST',
    headers: Object.assign({ 'content-type': 'application/json' }, headers),
    body: JSON.stringify({ audio_url: upload.upload_url, language_code: language || 'ar', speech_models: [provider.model === 'best' ? 'universal' : provider.model] }),
  });
  const created = await createRes.json().catch(() => null);
  if (!createRes.ok || !created || !created.id) {
    throw new UpstreamError((created && (created.error || created.message)) || 'AssemblyAI رفض الطلب', createRes.status);
  }
  // بنستنى لحد ما التفريغ يخلص (أقصى ٩٠ ثانية).
  for (let i = 0; i < 45; i++) {
    await new Promise((resolve) => setTimeout(resolve, 2000));
    const pollRes = await fetch(base + '/v2/transcript/' + encodeURIComponent(created.id), { headers });
    const poll = await pollRes.json().catch(() => null);
    if (!poll) continue;
    if (poll.status === 'completed') {
      const text = String(poll.text || '').trim();
      if (!text) throw new UpstreamError('مفيش كلام اتفهم في التسجيل', 0);
      return text;
    }
    if (poll.status === 'error') throw new UpstreamError(String(poll.error || 'AssemblyAI فشل في التفريغ'), 0);
  }
  throw new UpstreamError('التفريغ خد وقت أطول من المتوقع', 0);
}

// JSON2Video: بيركّب فيديو من مشاهد. مش توليد فيديو بالذكاء الاصطناعي.
// بنقسمها لخطوتين (إنشاء + سؤال عن الحالة) عشان الطلب ما يعلقش دقايق.
async function json2videoCreate(provider, { prompt, seconds }) {
  const base = trimSlash(provider.baseUrl);
  const length = Math.min(Math.max(Number(seconds) || 6, 3), 10);
  const createRes = await fetch(base + '/v2/movies', {
    method: 'POST',
    headers: { 'x-api-key': provider.key, 'content-type': 'application/json' },
    body: JSON.stringify({
      resolution: 'full-hd',
      scenes: [{
        duration: length,
        elements: [{
          type: 'text',
          text: String(prompt || '').slice(0, 200),
          // خط عربي: الستايل الافتراضي بيرسم العربي مربعات فاضية.
          settings: {
            'font-family': 'Cairo',
            'font-size': '64px',
            'font-weight': '700',
            color: '#ffffff',
            'text-align': 'center',
          },
        }],
      }],
    }),
  });
  const created = await createRes.json().catch(() => null);
  if (!createRes.ok || !created || !created.success || !created.project) {
    throw new UpstreamError((created && (created.message || created.error)) || 'JSON2Video رفض الطلب', createRes.status);
  }
  return { project: created.project, seconds: length };
}


// رفع ملف (صوت) على JSON2Video والحصول على رابط عام يستخدمه في التركيب.
async function json2videoUpload(provider, buffer, name, contentType) {
  const base = trimSlash(provider.baseUrl);
  const bytes = buffer && buffer.length ? buffer.length : 0;
  if (!bytes) throw new UpstreamError('الملف اللي هيترفع فاضي', 400);
  // الاسم لازم يكون فريد: نفس الاسم بيترفض 409 «الملف موجود» في الفيديو التاني.
  const clean = String(name || 'file').replace(/[^a-zA-Z0-9._-]/g, '_');
  const dot = clean.lastIndexOf('.');
  const stamp = Date.now().toString(36) + Math.random().toString(36).slice(2, 6);
  const unique = dot > 0 ? clean.slice(0, dot) + '-' + stamp + clean.slice(dot) : clean + '-' + stamp;
  const headers = { 'x-api-key': provider.key, 'content-type': 'application/json' };
  const res = await fetch(base + '/v2/media/file', {
    method: 'POST',
    headers: headers,
    body: JSON.stringify({ name: unique, contentType: contentType, size: bytes }),
  });
  const info = await res.json().catch(() => null);
  if (!res.ok || !info) throw new UpstreamError((info && info.message) || 'JSON2Video رفض إنشاء رابط الرفع', res.status);
  const uploadUrl = info.uploadUrl || info.upload_url || (info.file && info.file.uploadUrl);
  // الرد بيرجّع الرابط العام في fileUrl — من غيره كان كل مشهد بيفشل.
  const publicUrl = info.fileUrl || info.url || info.publicUrl || info.public_url || (info.file && info.file.url);
  if (!uploadUrl) throw new UpstreamError('JSON2Video مارجعش رابط رفع', 0);
  const put = await fetch(uploadUrl, { method: 'PUT', headers: { 'content-type': contentType }, body: buffer });
  if (!put.ok) throw new UpstreamError('رفع الملف على JSON2Video فشل (' + put.status + ')', put.status);
  if (!publicUrl) throw new UpstreamError('JSON2Video مارجعش رابط عام للملف — الرد: ' + JSON.stringify(info).slice(0, 260), 0);
  return publicUrl;
}

// كابشن الفيديو: أقصى ٣٤ حرف في السطر، وسطرين بالكتير — عشان ما يتقصّش على الشاشة.
function wrapCaption(value) {
  const words = String(value || '').replace(/\s+/g, ' ').trim().split(' ').filter(Boolean);
  const lines = [];
  let line = '';
  for (const word of words) {
    if (line && (line + ' ' + word).length > 34) { lines.push(line); line = word; } else { line = line ? line + ' ' + word : word; }
    if (lines.length === 2) break;
  }
  if (lines.length < 2 && line) lines.push(line);
  return lines.join('\n').slice(0, 80);
}

// فيديو من مشاهد: صورة + كابشن + تعليق صوتي لكل مشهد، والتجميع عند JSON2Video.
async function json2videoStory(provider, { scenes }) {
  const base = trimSlash(provider.baseUrl);
  const list = (Array.isArray(scenes) ? scenes : []).slice(0, 6).map((scene) => ({
    duration: Math.min(Math.max(Number(scene.duration) || 6, 3), 10),
    elements: [
      // الصورة لازم تملأ الكادر: من غير resize كانت بتطلع على الشمال وأسود على اليمين.
      { type: 'image', src: scene.imageUrl, resize: 'cover', position: 'center-center', zoom: 1 },
      // الكابشن الطويل بيتقص من الجناب على الشاشة، فبنجزّئه على سطرين بحجم أصغر.
      { type: 'text', text: wrapCaption(scene.caption), settings: { 'font-family': 'Cairo', 'font-size': '44px', 'font-weight': '700', color: '#ffffff', 'text-align': 'center', position: 'bottom', width: 1600 } },
      scene.audioUrl ? { type: 'audio', src: scene.audioUrl, volume: 1 } : null,
    ].filter(Boolean),
  }));
  if (!list.length) throw new UpstreamError('مفيش مشاهد', 400);
  const res = await fetch(base + '/v2/movies', {
    method: 'POST',
    headers: { 'x-api-key': provider.key, 'content-type': 'application/json' },
    body: JSON.stringify({ resolution: 'full-hd', scenes: list }),
  });
  const created = await res.json().catch(() => null);
  if (!res.ok || !created || !created.success || !created.project) {
    throw new UpstreamError((created && (created.message || created.error)) || 'JSON2Video رفض تركيب الفيديو', res.status);
  }
  return { project: created.project, scenes: list.length };
}

async function json2videoStatus(provider, project) {
  const base = trimSlash(provider.baseUrl);
  const pollRes = await fetch(base + '/v2/movies?project=' + encodeURIComponent(project), { headers: { 'x-api-key': provider.key } });
  const poll = await pollRes.json().catch(() => null);
  if (!pollRes.ok) throw new UpstreamError((poll && poll.message) || 'JSON2Video رفض السؤال عن الحالة', pollRes.status);
  const movie = poll && poll.movie;
  if (!movie) return { status: 'queued' };
  if (movie.status === 'done' && movie.url) return { status: 'done', url: movie.url };
  if (movie.status === 'failed') return { status: 'failed', error: 'JSON2Video فشل في تجهيز الفيديو' };
  if (movie.status === 'error') return { status: 'error', error: String(movie.message || movie.error || 'خطأ من JSON2Video').slice(0, 300) };
  return { status: movie.status || 'queued' };
}


// كتالوج Cloudflare بيتغيّر من غير ما حد يلمسنا: موديل ممكن يتشال في أي يوم (410).
// بنسأل الكتالوج بنفسه وقت الحاجة، ونختار موديل نصي شغال بدل ما نقع.
const cfCatalogCache = { at: 0, ids: [] };
async function cloudflareLiveModels(provider) {
  if (Date.now() - cfCatalogCache.at < 600000 && cfCatalogCache.ids.length) return cfCatalogCache.ids;
  try {
    const res = await fetch(trimSlash(provider.baseUrl) + '/' + encodeURIComponent(provider.accountId) + '/ai/models/search?task=Text%20Generation&per_page=50', {
      headers: { authorization: 'Bearer ' + provider.key },
      signal: AbortSignal.timeout(8000),
    });
    if (!res.ok) return cfCatalogCache.ids;
    const data = await res.json();
    const ids = (data && Array.isArray(data.result) ? data.result : [])
      .map((item) => String((item && (item.name || item.id)) || '').trim())
      .filter((id) => id && id.indexOf('@cf/') === 0);
    if (ids.length) {
      cfCatalogCache.at = Date.now();
      cfCatalogCache.ids = ids;
      console.log('[providers] cloudflare catalog: ' + ids.slice(0, 6).join(', '));
    }
    return ids;
  } catch (_) {
    return cfCatalogCache.ids;
  }
}

// Cloudflare Workers AI بواجهة متوافقة مع OpenAI.
// سقف نيورون يومي للشات على Cloudflare: الحصة (١٠٬٠٠٠) للصور الأول،
// والشات ياخد منها ٢٠٠٠ بالكتير. الرقم مقاس من أسعار Cloudflare نفسها
// (llama-3.3-70b: ٢٦٬٦٦٨ نيورون/مليون توكن إدخال، ٢٠٤٬٨٠٥/مليون إخراج).
const CF_CHAT_NEURON_CAP = Math.max(0, Number(process.env.CF_CHAT_NEURON_CAP || 2000));
let cfChatDay = '';
let cfChatNeurons = 0;
function cfChatDayKey() { return new Date().toISOString().slice(0, 10); }
function cfChatBudgetLeft() {
  const today = cfChatDayKey();
  if (cfChatDay !== today) { cfChatDay = today; cfChatNeurons = 0; }
  return Math.max(0, CF_CHAT_NEURON_CAP - cfChatNeurons);
}
function cfChatSpend(inputChars, outputChars) {
  const inTok = Math.ceil(Number(inputChars || 0) / 4);
  const outTok = Math.ceil(Number(outputChars || 0) / 4);
  cfChatNeurons += inTok * 0.026668 + outTok * 0.204805;
  try { console.log('[cf] chat neurons=' + Math.round(cfChatNeurons) + '/' + CF_CHAT_NEURON_CAP); } catch (_) {}
}

async function cloudflareChat(provider, { messages, attachments, system, signal }) {
  if (!provider.accountId) throw new UpstreamError('Cloudflare: مفيش account id', 0);
  if (cfChatBudgetLeft() <= 0) throw new UpstreamError('Cloudflare chat: سقف الشات اليومي خلص (الحصة محفوظة للصور)', 429);
  const list = [];
  if (system) list.push({ role: 'system', content: system });
  (messages || []).forEach((message) => list.push({ role: message.role === 'assistant' ? 'assistant' : 'user', content: String(message.content || '') }));
  const models = [provider.model].concat(Array.isArray(provider.modelFallbacks) ? provider.modelFallbacks : []);
  let askedCatalog = false;
  let lastError = null;
  for (let index = 0; index < models.length; index += 1) {
    const model = models[index];
    try {
      const res = await fetch(trimSlash(provider.baseUrl) + '/' + encodeURIComponent(provider.accountId) + '/ai/v1/chat/completions', {
        method: 'POST',
        headers: { 'content-type': 'application/json', authorization: 'Bearer ' + provider.key },
        body: JSON.stringify({ model: model, messages: list, max_tokens: 1024 }),
        signal: signal || AbortSignal.timeout(60000),
      });
      const text = await res.text();
      if (!res.ok) {
        lastError = new UpstreamError('Cloudflare ' + res.status + ': ' + text.slice(0, 160), res.status);
        // 410 أو كلمة deprecated: الموديل اتشال. نسأل الكتالوج ونجرّب اللي شغال.
        const retired = res.status === 410 || /deprecat/i.test(text);
        if (retired && !askedCatalog) {
          askedCatalog = true;
          const live = await cloudflareLiveModels(provider);
          const extra = live.filter((id) => models.indexOf(id) === -1).slice(0, 2);
          if (extra.length) {
            console.log('[providers] cloudflare model ' + model + ' retired, trying catalog models: ' + extra.join(', '));
            extra.forEach((id) => models.push(id));
          }
        }
        continue;
      }
      let data = null;
      try { data = JSON.parse(text); } catch (_) { lastError = new UpstreamError('Cloudflare: رد مش JSON', 0); continue; }
      const content = data && data.choices && data.choices[0] && data.choices[0].message && data.choices[0].message.content;
      if (!content) { lastError = new UpstreamError('رد فاضي من Cloudflare', 0); continue; }
      if (model !== provider.model) console.log('[providers] ' + provider.id + ' answered with fallback model ' + model);
      cfChatSpend(list.reduce((n, item) => n + String(item.content || '').length, 0), String(content).length);
      return String(content).trim();
    } catch (error) {
      lastError = error && error.name === 'AbortError' ? new UpstreamError('Cloudflare اتأخر في الرد', 0) : error;
    }
  }
  throw lastError || new UpstreamError('Cloudflare فشل', 0);
}

async function transcribe(provider, { audio, mimeType, language }) {
  if (provider.kind === 'gemini') return geminiTranscribe(provider, { audio, mimeType });
  if (provider.kind === 'deepgram') return deepgramTranscribe(provider, { audio, mimeType, language });
  if (provider.kind === 'assemblyai') return assemblyTranscribe(provider, { audio, mimeType, language });
  const buffer = Buffer.from(audio, 'base64');
  if (!buffer.length) throw new UpstreamError('الملف الصوتي فاضي', 400);

  const form = new FormData();
  form.append(
    'file',
    new Blob([buffer], { type: mimeType || 'audio/webm' }),
    'audio.' + extensionFor(mimeType)
  );
  form.append('model', provider.model);
  form.append('response_format', 'json');
  if (language) form.append('language', language);

  const data = await postForm(trimSlash(provider.baseUrl) + '/audio/transcriptions', {
    headers: { authorization: 'Bearer ' + provider.key },
    form,
    timeoutMs: 90000,
  });

  const text = textOf(data && data.text);
  if (!text) throw new UpstreamError('مفيش كلام اتفهم في التسجيل', 0);
  return text;
}

// ---------- نص لصوت ----------

async function elevenTts(provider, { text, voice }) {
  const voiceId = voice || provider.voice;
  const result = await postBinary(
    trimSlash(provider.baseUrl) + '/text-to-speech/' + encodeURIComponent(voiceId),
    {
      headers: {
        'xi-api-key': provider.key,
        'content-type': 'application/json',
        accept: 'audio/mpeg',
      },
      body: JSON.stringify({ text, model_id: provider.model }),
      timeoutMs: 60000,
    }
  );

  return {
    mimeType: result.mimeType.split(';')[0] || 'audio/mpeg',
    data: result.buffer.toString('base64'),
  };
}

// edge-tts: مكتبة بايثون مجانية بتستخدم خدمة القراءة الصوتية بتاعة Microsoft Edge.
// مفيش مفتاح، بس لازم تكون متسطّبة على السيرفر.
let edgeCache = null;

function detectEdgeTts() {
  if (edgeCache !== null) return Promise.resolve(edgeCache);
  // مش بنكتفي بالاستيراد: بنجرّب توليد جملة قصيرة فعلًا، عشان القايمة
  // متعرضش صوت بيقول إنه جاهز وبعدين يفشل عند المستخدم.
  const probe = path.join(os.tmpdir(), 'tts-probe-' + Date.now() + '.mp3');
  return new Promise((resolve) => {
    execFile(
      'python3',
      ['-m', 'edge_tts', '--voice', 'ar-EG-ShakirNeural', '--text', 'تجربة', '--write-media', probe],
      { timeout: 25000 },
      (error) => {
        let ok = !error;
        if (ok) {
          try { ok = fs.statSync(probe).size > 500; } catch (_) { ok = false; }
        }
        try { fs.unlinkSync(probe); } catch (_) {}
        edgeCache = ok;
        resolve(edgeCache);
      }
    );
  });
}

async function edgeTts(provider, { text, voice }) {
  const available = await detectEdgeTts();
  if (!available) {
    throw new UpstreamError('edge-tts مش متسطّب على السيرفر', 0);
  }

  const wanted = String(voice || '');
  const voiceName = /^[a-z]{2}-[A-Z]{2}-/.test(wanted) ? wanted : provider.model;
  const target = path.join(
    os.tmpdir(),
    'tts-' + Date.now() + '-' + Math.random().toString(16).slice(2) + '.mp3'
  );

  await new Promise((resolve, reject) => {
    execFile(
      'python3',
      ['-m', 'edge_tts', '--voice', voiceName, '--text', text, '--write-media', target],
      { timeout: 60000, maxBuffer: 1024 * 1024 },
      (error, _stdout, stderr) => {
        if (error) {
          reject(new UpstreamError('edge-tts فشل: ' + String(stderr || error.message).slice(0, 200), 0));
          return;
        }
        resolve();
      }
    );
  });

  try {
    const buffer = await fs.promises.readFile(target);
    if (!buffer.length) throw new UpstreamError('edge-tts رجّع ملف فاضي', 0);
    return { mimeType: 'audio/mpeg', data: buffer.toString('base64') };
  } finally {
    fs.promises.unlink(target).catch(() => {});
  }
}


// Gemini TTS: بيرجّع صوت PCM خام (L16، 24 كيلو، مونو). بنلفّه في رأس WAV
// عشان المتصفح يشغّله على طول من غير أي مكتبة.
function pcmToWav(base64Pcm, sampleRate) {
  const pcm = Buffer.from(base64Pcm, 'base64');
  const header = Buffer.alloc(44);
  header.write('RIFF', 0);
  header.writeUInt32LE(36 + pcm.length, 4);
  header.write('WAVE', 8);
  header.write('fmt ', 12);
  header.writeUInt32LE(16, 16);
  header.writeUInt16LE(1, 20);
  header.writeUInt16LE(1, 22);
  header.writeUInt32LE(sampleRate, 24);
  header.writeUInt32LE(sampleRate * 2, 28);
  header.writeUInt16LE(2, 32);
  header.writeUInt16LE(16, 34);
  header.write('data', 36);
  header.writeUInt32LE(pcm.length, 40);
  return Buffer.concat([header, pcm]);
}

async function geminiTts(provider, { text, voice }) {
  const wanted = String(voice || '');
  const voiceName = /^ar-/.test(wanted) ? provider.voice || 'Algenib' : wanted || provider.voice || 'Algenib';
  const url =
    trimSlash(provider.baseUrl) + '/models/' + encodeURIComponent(provider.model) + ':generateContent';

  const data = await postJson(url, {
    headers: { 'x-goog-api-key': provider.key },
    body: {
      contents: [
        {
          parts: [
            {
              text:
                'اقرأ النص الآتي حرفيًا بصوت طبيعي، ولا تضف أي كلام من عندك: ' + text,
            },
          ],
        },
      ],
      generationConfig: {
        responseModalities: ['AUDIO'],
        speechConfig: { voiceConfig: { prebuiltVoiceConfig: { voiceName } } },
      },
    },
    timeoutMs: 60000,
  });

  const parts = (data && data.candidates && data.candidates[0] && data.candidates[0].content &&
    data.candidates[0].content.parts) || [];
  const inline = parts.map((part) => part && part.inlineData).find(Boolean);
  if (!inline || !inline.data) {
    throw new UpstreamError('Gemini TTS ما رجّعش صوت', 0);
  }
  const rateMatch = /rate=(\d+)/.exec(inline.mimeType || '');
  const sampleRate = rateMatch ? parseInt(rateMatch[1], 10) : 24000;
  const wav = pcmToWav(inline.data, sampleRate);
  return { mimeType: 'audio/wav', data: wav.toString('base64') };
}

// نطق مجاني من غير مفتاح: نقطة Google Translate. مناسبة للعربي وبترجّع mp3.
async function gttsSpeak(provider, { text }) {
  const clean = String(text || '').trim().slice(0, 200);
  if (!clean) throw new UpstreamError('مفيش نص اتحوّل لصوت', 400);
  const lang = String(provider.model || 'ar');
  const url = trimSlash(provider.baseUrl) + '/translate_tts?ie=UTF-8&client=tw-ob&tl=' +
    encodeURIComponent(lang) + '&q=' + encodeURIComponent(clean);
  const res = await fetch(url, {
    headers: { 'user-agent': 'Mozilla/5.0', referer: 'https://translate.google.com/' },
    signal: AbortSignal.timeout(30000),
  });
  if (!res.ok) throw new UpstreamError('gtts رفض (' + res.status + ')', res.status);
  const buffer = Buffer.from(await res.arrayBuffer());
  if (buffer.length < 2000) throw new UpstreamError('gtts رجّع صوت فاضي', 0);
  return { mimeType: 'audio/mpeg', data: buffer.toString('base64') };
}

async function tts(provider, request) {
  const text = textOf(request.text);
  if (!text) throw new UpstreamError('مفيش نص اتحوّل لصوت', 400);

  if (provider.kind === 'gemini-tts') return geminiTts(provider, { text, voice: request.voice });
  if (provider.kind === 'elevenlabs') return elevenTts(provider, { text, voice: request.voice });
  if (provider.kind === 'gtts') return gttsSpeak(provider, { text });
  if (provider.kind === 'edge-tts') return edgeTts(provider, { text, voice: request.voice });
  throw new UpstreamError('المزوّد ده مش بيعمل صوت', 400);
}

// ---------- توليد صور ----------

async function falImage(provider, { prompt }) {
  const data = await postJson(trimSlash(provider.baseUrl) + '/' + provider.model, {
    headers: { authorization: 'Key ' + provider.key },
    body: { prompt, num_images: 1, image_size: 'square_hd' },
    timeoutMs: 120000,
  });

  const first = data && data.images && data.images[0];
  const url = first && (first.url || first.image_url);
  if (!url) throw new UpstreamError('fal مرجّعش صورة', 0);
  return { url };
}

async function openaiImage(provider, { prompt }) {
  const data = await postJson(trimSlash(provider.baseUrl) + '/images/generations', {
    headers: { authorization: 'Bearer ' + provider.key },
    body: {
      model: provider.imageModel,
      prompt,
      n: 1,
      size: '1024x1024',
    },
    timeoutMs: 120000,
  });

  const first = data && data.data && data.data[0];
  if (!first) throw new UpstreamError('مزوّد الصور مرجّعش صورة', 0);
  if (first.b64_json) {
    return { dataUrl: 'data:image/png;base64,' + first.b64_json };
  }
  if (first.url) return { url: first.url };
  throw new UpstreamError('مزوّد الصور مرجّعش صورة', 0);
}


// تنزيل صورة من رابط وتحويلها لـ data URL عشان المتصفح يعرضها على طول.
async function fetchAsDataUrl(url, fallbackMime) {
  const res = await fetch(url, { signal: AbortSignal.timeout(60000) });
  if (!res.ok) throw new UpstreamError('مقدرتش أنزّل الصورة', res.status);
  const mime = (res.headers.get('content-type') || fallbackMime || 'image/png').split(';')[0];
  const buffer = Buffer.from(await res.arrayBuffer());
  if (!buffer.length) throw new UpstreamError('الصورة رجعت فاضية', 0);
  return { dataUrl: 'data:' + mime + ';base64,' + buffer.toString('base64'), mime };
}

async function grexImage(provider, { prompt }) {
  const data = await postJson(trimSlash(provider.baseUrl) + '/api/v1/images/generations', {
    headers: { 'content-type': 'application/json' },
    body: { prompt, n: 1, size: '1024x1024' },
    timeoutMs: 60000,
  });
  const first = data && Array.isArray(data.data) ? data.data[0] : null;
  if (!first || !first.url) throw new UpstreamError('مزوّد الصور ما رجّعش صورة', 0);
  return fetchAsDataUrl(first.url, 'image/webp');
}

async function geminiImage(provider, { prompt }) {
  const url =
    trimSlash(provider.baseUrl) + '/models/' + encodeURIComponent(provider.model) + ':generateContent';
  const res = await fetch(url, {
    method: 'POST',
    headers: { 'content-type': 'application/json', 'x-goog-api-key': provider.key },
    body: JSON.stringify({
      contents: [{ role: 'user', parts: [{ text: prompt }] }],
      generationConfig: { responseModalities: ['IMAGE'] },
    }),
    signal: AbortSignal.timeout(90000),
  });
  const text = await res.text();
  if (!res.ok) throw new UpstreamError('Gemini image ' + res.status + ': ' + text.slice(0, 160), res.status);
  let data = {};
  try { data = JSON.parse(text); } catch (error) { throw new UpstreamError('Gemini image: رد مش JSON', 0); }
  const parts = (data.candidates && data.candidates[0] && data.candidates[0].content && data.candidates[0].content.parts) || [];
  const part = parts.find((item) => (item.inlineData && item.inlineData.data) || (item.inline_data && item.inline_data.data));
  if (!part) throw new UpstreamError('Gemini image: مفيش صورة في الرد', 0);
  const inline = part.inlineData || part.inline_data;
  const mime = inline.mimeType || inline.mime_type || 'image/png';
  return { dataUrl: 'data:' + mime + ';base64,' + inline.data, mime };
}

// الصور الأولوية: لو Cloudflare رجّع 429 (الحصة اليومية خلصت) بنعلّم الفلاج ده،
// والبحث الدلالي بيسيب مكانه ويرجع للبحث الكلمي بدل ما يزاحم الصور على نفس الحصة.
// 429 من Cloudflare غالبًا حد معدل مؤقت، مش حصة يومية خلصت. العلم القديم كان بيفضل
// قافل كل ميزات Cloudflare لحد إعادة تشغيل الـinstance. دلوقتي: مهلة قصيرة وبعدها بنجرب تاني.
const CLOUDFLARE_COOLDOWN_MS = Math.max(1, Number(process.env.CLOUDFLARE_COOLDOWN_MIN || 10)) * 60 * 1000;
let cloudflareQuotaOutAt = 0;
function cloudflareQuotaExhausted() {
  if (!cloudflareQuotaOutAt) return false;
  if (Date.now() - cloudflareQuotaOutAt > CLOUDFLARE_COOLDOWN_MS) {
    cloudflareQuotaOutAt = 0;
    try { console.log('[cf] cooldown ended, retrying cloudflare'); } catch (_) {}
    return false;
  }
  return true;
}

// embeddings من نفس حساب Cloudflare: موديل متعدد اللغات، والناتج متجه أرقام.
async function cloudflareEmbedding(provider, text) {
  if (!provider || !provider.accountId || !provider.key) throw new UpstreamError('Cloudflare: مفيش حساب', 0);
  if (cloudflareQuotaExhausted()) throw new UpstreamError('Cloudflare: الحصة خلصت', 429);
  const url = trimSlash(provider.baseUrl) + '/' + encodeURIComponent(provider.accountId) + '/ai/run/@cf/baai/bge-m3';
  const res = await fetch(url, {
    method: 'POST',
    headers: { 'content-type': 'application/json', authorization: 'Bearer ' + provider.key },
    body: JSON.stringify({ text: [String(text || '').slice(0, 2000)] }),
    signal: AbortSignal.timeout(20000),
  });
  const body = await res.text();
  if (res.status === 429) { cloudflareQuotaOutAt = Date.now(); throw new UpstreamError('Cloudflare: الحصة خلصت', 429); }
  if (!res.ok) throw new UpstreamError('Cloudflare embedding ' + res.status + ': ' + body.slice(0, 120), res.status);
  let data = {};
  try { data = JSON.parse(body); } catch (error) { throw new UpstreamError('Cloudflare embedding: رد مش JSON', 0); }
  const vector = data && data.result && data.result.data && data.result.data[0];
  if (!Array.isArray(vector) || !vector.length) throw new UpstreamError('Cloudflare embedding: مفيش متجه', 0);
  return vector;
}

// قراية صور بخط اليد: موديل رؤية على Cloudflare (مجاني ضمن نفس الحصة).
// بيرجّع نص عربي لو عرف، وفاضي لو مش واثق — والسيرفر بيقرر بعدها.
async function cloudflareVision(provider, { imageBase64, mimeType, prompt }) {
  if (!provider || !provider.accountId || !provider.key) throw new UpstreamError('Cloudflare: مفيش حساب', 0);
  if (cloudflareQuotaExhausted()) throw new UpstreamError('Cloudflare: الحصة خلصت', 429);
  const buffer = Buffer.from(String(imageBase64 || ''), 'base64');
  if (!buffer.length) throw new UpstreamError('الصورة فاضية', 400);
  const models = ['@cf/meta/llama-3.2-11b-vision-instruct', '@cf/llava-hf/llava-1.5-7b-hf'];
  let lastError = null;
  for (const model of models) {
    try {
      const url = trimSlash(provider.baseUrl) + '/' + encodeURIComponent(provider.accountId) + '/ai/run/' + model;
      const res = await fetch(url, {
        method: 'POST',
        headers: { 'content-type': 'application/json', authorization: 'Bearer ' + provider.key },
        body: JSON.stringify({ image: Array.from(buffer), prompt: String(prompt || 'Describe the image').slice(0, 1024), max_tokens: 512 }),
        signal: AbortSignal.timeout(45000),
      });
      const body = await res.text();
      if (res.status === 429) { cloudflareQuotaOutAt = Date.now(); throw new UpstreamError('Cloudflare: الحصة خلصت', 429); }
      if (!res.ok) { lastError = new UpstreamError('Cloudflare vision ' + res.status + ': ' + body.slice(0, 160), res.status); continue; }
      let data = {};
      try { data = JSON.parse(body); } catch (error) { lastError = new UpstreamError('Cloudflare vision: رد مش JSON', 0); continue; }
      const text = (data && data.result && (data.result.description || data.result.response || data.result.text)) || '';
      const clean = String(text || '').trim();
      if (!clean) { lastError = new UpstreamError('Cloudflare vision: رد فاضي', 0); continue; }
      return clean;
    } catch (error) {
      lastError = error;
    }
  }
  throw lastError || new UpstreamError('Cloudflare vision فشل', 0);
}

async function cloudflareImage(provider, { prompt, width, height }) {
  if (!provider.accountId) throw new UpstreamError('Cloudflare: مفيش account id', 0);
  const url =
    trimSlash(provider.baseUrl) + '/' + encodeURIComponent(provider.accountId) + '/ai/run/' + provider.model;
  const res = await fetch(url, {
    method: 'POST',
    headers: { 'content-type': 'application/json', authorization: 'Bearer ' + provider.key },
    // flux-1-schnell بيرفض width/height تمامًا («Additional properties not allowed»)،
    // فالمقاس مش بنبعته للموديل — بيتظبط بعدين أو بموديل تاني.
    body: JSON.stringify({ prompt: String(prompt).slice(0, 2048), steps: 4 }),
    signal: AbortSignal.timeout(90000),
  });
  const text = await res.text();
  if (res.status === 429) cloudflareQuotaOutAt = Date.now();
  if (!res.ok) throw new UpstreamError('Cloudflare image ' + res.status + ': ' + text.slice(0, 160), res.status);
  let data = {};
  try { data = JSON.parse(text); } catch (error) { throw new UpstreamError('Cloudflare image: رد مش JSON', 0); }
  const base64 = (data.result && (data.result.image || (data.result.images && data.result.images[0]))) || data.image;
  if (!base64 || typeof base64 !== 'string') throw new UpstreamError('Cloudflare image: مفيش صورة في الرد', 0);
  return { dataUrl: 'data:image/jpeg;base64,' + base64, mime: 'image/jpeg' };
}

async function pollinationsImage(provider, { prompt, size }) {
  // المفتاح بقى إلزامي على الـroute ده (401 من غيره). بنبعته دايمًا لو موجود،
  // و401 معناها «المفتاح مش متاح» مش فشل عام.
  const authHeaders = provider.key ? { Authorization: 'Bearer ' + provider.key } : {};
  const buildUrl = () =>
    trimSlash(provider.baseUrl) +
    '/image/' +
    encodeURIComponent(prompt) +
    '?width=' + (size === 'portrait-small' ? 512 : size === 'portrait' ? 576 : 1024) + '&height=' + (size === 'portrait-small' ? 768 : 1024) + '&nologo=true&seed=' +
    Math.floor(Math.random() * 1000000);

  // الفري تير: صورة واحدة كل ٤٥ ثانية على نفس الشبكة (والسيرفر بيتشارك في IP واحد)،
  // فبنجرّب تاني بعد المدة اللي بوليناشنز بيقولها بدل ما نفشل من أول مرة.
  let res = await fetch(buildUrl(), { headers: authHeaders, signal: AbortSignal.timeout(60000) });
  if (res.status === 402) {
    let waitSeconds = 40;
    try {
      const text = await res.text();
      const match = /retry after\s*(\d+)/i.exec(text);
      if (match) waitSeconds = Math.min(45, Math.max(5, Number(match[1])));
    } catch (_) {}
    await new Promise((resolve) => setTimeout(resolve, waitSeconds * 1000));
    res = await fetch(buildUrl(), { headers: authHeaders, signal: AbortSignal.timeout(60000) });
  }
  if (res.status === 401 || res.status === 403) throw new UpstreamError('Pollinations: المفتاح مش متاح', res.status);
  if (!res.ok) throw new UpstreamError('مزوّد الصور مش مستجيب', res.status);
  const mime = (res.headers.get('content-type') || 'image/jpeg').split(';')[0];
  const buffer = Buffer.from(await res.arrayBuffer());
  if (!buffer.length) throw new UpstreamError('الصورة رجعت فاضية', 0);
  return { dataUrl: 'data:' + mime + ';base64,' + buffer.toString('base64'), mime };
}

// Stable Horde: مجاني بمفتاح مسجّل (إيميل بس). الطابور بيبقى طويل جدًا للمجهول،
// فبنسقّف الانتظار تحت مهلة المشهد، ولو مطوّل بنلغي الشغل ونسيب السلسلة تكمّل.
async function stableHordeImage(provider, { prompt }) {
  const key = provider.key || '0000000000';
  const base = trimSlash(provider.baseUrl) || 'https://stablehorde.net/api/v2';
  const headers = { 'Content-Type': 'application/json', apikey: key, 'Client-Agent': 'miki:1.0' };
  const submit = await fetch(base + '/generate/async', {
    method: 'POST',
    headers: headers,
    body: JSON.stringify({
      prompt: String(prompt).slice(0, 900),
      params: { width: 768, height: 768, steps: 20, n: 1, sampler_name: 'k_euler' },
      nsfw: false,
      censor_nsfw: true,
      models: ['stable_diffusion'],
    }),
    signal: AbortSignal.timeout(20000),
  });
  if (!submit.ok) throw new UpstreamError('Horde ' + submit.status, submit.status);
  let created = {};
  try { created = await submit.json(); } catch (_) { created = {}; }
  const id = created && created.id;
  if (!id) throw new UpstreamError('Horde: مفيش رقم شغل', 0);
  const deadline = Date.now() + 50000;
  while (Date.now() < deadline) {
    await new Promise((resolve) => setTimeout(resolve, 4000));
    let st = null;
    try {
      st = await fetch(base + '/generate/status/' + id, { headers: { apikey: key }, signal: AbortSignal.timeout(12000) });
    } catch (_) { continue; }
    if (!st || !st.ok) continue;
    let data = {};
    try { data = await st.json(); } catch (_) { continue; }
    if (data.faulted) throw new UpstreamError('Horde: الشغل فشل', 0);
    const gen = data.generations && data.generations[0];
    if (data.done && gen && gen.img) {
      const img = await fetch(gen.img, { signal: AbortSignal.timeout(20000) });
      if (!img.ok) throw new UpstreamError('Horde: تحميل الصورة فشل', img.status);
      const mime = (img.headers.get('content-type') || 'image/webp').split(';')[0];
      const buffer = Buffer.from(await img.arrayBuffer());
      if (!buffer.length) throw new UpstreamError('Horde: صورة فاضية', 0);
      return { dataUrl: 'data:' + mime + ';base64,' + buffer.toString('base64'), mime };
    }
  }
  try {
    await fetch(base + '/generate/status/' + id, { method: 'DELETE', headers: { apikey: key }, signal: AbortSignal.timeout(10000) });
  } catch (_) {}
  throw new UpstreamError('Horde: الطابور طويل، الشغل اتلغى', 0);
}

async function image(provider, request) {
  const prompt = textOf(request.prompt);
  if (!prompt) throw new UpstreamError('مفيش وصف للصورة', 400);

  if (provider.kind === 'gemini-image') return geminiImage(provider, { prompt });
  if (provider.kind === 'cloudflare-image') return cloudflareImage(provider, { prompt, width: request.width, height: request.height });
  if (provider.kind === 'grexlabs') return grexImage(provider, { prompt });
  if (provider.kind === 'stable-horde') return stableHordeImage(provider, { prompt });
  if (provider.kind === 'pollinations') return pollinationsImage(provider, { prompt: prompt, size: request.size });
  if (provider.kind === 'fal') return falImage(provider, { prompt });
  if (provider.kind === 'openai-chat') return openaiImage(provider, { prompt });
  throw new UpstreamError('المزوّد ده مش بيعمل صور', 400);
}

module.exports = {
  cloudflareEmbedding,
  cloudflareVision,
  cloudflareQuotaExhausted,
  DEFAULT_SYSTEM,
  chat,
  chatStream,
  answerWithUrls,
  geminiTranscribe,
  transcribe,
  json2videoCreate,
  json2videoStatus,
  json2videoUpload,
  json2videoStory,
  tts,
  image,
  detectEdgeTts,
  normalizeMessages,
};
