'use strict';

// سجل المزوّدين (registry).
// كل مزوّد ليه: معرّف، اسم، متغير المفتاح، القدرات اللي بيشغّلها، والموديل الافتراضي.
// المفاتيح بتتقرأ من process.env بس. أي مفتاح ناقص = القدرة بتاعته مقفولة، والباقي شغال عادي.

const keypool = require('./lib/keypool');

const PROVIDERS = [
  {
    id: 'gemini',
    priority: 10,
    name: 'Google Gemini',
    keyEnv: 'GEMINI_API_KEY',
    capabilities: ['chat', 'vision', 'transcribe'],
    defaultModel: 'gemini-3.1-flash-lite',
    // كل موديل ليه حد يومي منفصل في الطبقة المجانية، فبنوزّع الحمل بدل ما نقف
    // على أول موديل يوصل حده (شوف لوحة Rate Limit في AI Studio).
    modelFallbacks: [
      'gemini-3.5-flash-lite',
      'gemini-3.6-flash',
      'gemini-3.8-flash',
    ],
    modelEnv: 'GEMINI_MODEL',
    baseUrl: 'https://generativelanguage.googleapis.com/v1beta',
    baseUrlEnv: 'GEMINI_BASE_URL',
    kind: 'gemini',
    handles: ['image', 'pdf'],
  },
  {
    id: 'groq',
    name: 'Groq (Whisper)',
    keyEnv: 'GROQ_API_KEY',
    capabilities: ['transcribe'],
    defaultModel: 'whisper-large-v3-turbo',
    modelEnv: 'GROQ_MODEL',
    baseUrl: 'https://api.groq.com/openai/v1',
    baseUrlEnv: 'GROQ_BASE_URL',
    kind: 'openai-audio',
  },
  {
    // Cloudflare Workers AI للنص: نفس المفتاح الموجود للصور. مجاني (١٠٠٠٠ neuron يوميًا).
    id: 'cloudflare-chat',
    name: 'Cloudflare Workers AI (نص)',
    keyEnv: 'CLOUDFLARE_API_TOKEN',
    accountIdEnv: 'CLOUDFLARE_ACCOUNT_ID',
    // خطة أخيرة بس: أولوية ٩٩٩ يعني مبيتستخدمش غير لما جوجل وOpenRouter وكل حاجة تفشل،
    // عشان نيورونات Cloudflare تفضل للصور. (شيله خالص كان بيوقّع الشات في الأيام اللي جوجل فيها مخلص.)
    capabilities: ['chat'],
    defaultModel: '@cf/meta/llama-3.3-70b-instruct-fp8-fast',
    modelFallbacks: ['@cf/meta/llama-3.1-8b-instruct'],
    modelEnv: 'CLOUDFLARE_CHAT_MODEL',
    baseUrl: 'https://api.cloudflare.com/client/v4/accounts',
    baseUrlEnv: 'CLOUDFLARE_BASE_URL',
    kind: 'cloudflare-ai-chat',
    priority: 999,
  },
  {
    id: 'groq-chat',
    name: 'Groq',
    keyEnv: 'GROQ_API_KEY',
    capabilities: ['chat'],
    // عربيته أنضف واحدة في المقارنة (٢٤/١٢): مفيش كلمات مكسّرة، ومابيخترعش أرقام.
    defaultModel: 'openai/gpt-oss-120b',
    // بدائل على نفس المفتاح لو الموديل الأول رفض أو رجع فاضي.
    modelFallbacks: ['openai/gpt-oss-20b', 'qwen/qwen3.8-27b'],
    modelEnv: 'GROQ_CHAT_MODEL',
    baseUrl: 'https://api.groq.com/openai/v1',
    baseUrlEnv: 'GROQ_CHAT_BASE_URL',
    kind: 'openai-chat',
    handles: [],
  },
  {
    id: 'openrouter',
    priority: 90,
    name: 'OpenRouter',
    keyEnv: 'OPENROUTER_API_KEY',
    capabilities: ['chat'],
    defaultModel: 'z-ai/glm-5.3:free',
    // بدائل مجانية بنفس القدرة: لو الأول مضروب 429 بنكمّل على اللي بعده.
    modelFallbacks: [
      'google/gemma-4-31b-it:free',
      'prime-intellect/intellect-4:free',
      'nvidia/nemotron-3.5-lightning:free',
      'google/gemma-4-26b-a4b-it:free',
    ],
    modelEnv: 'OPENROUTER_MODEL',
    baseUrl: 'https://openrouter.ai/api/v1',
    baseUrlEnv: 'OPENROUTER_BASE_URL',
    kind: 'openai-chat',
    handles: [],
  },
  {
    id: 'cerebras',
    name: 'Cerebras',
    keyEnv: 'CEREBRAS_API_KEY',
    capabilities: ['chat'],
    defaultModel: 'llama-3.3-70b',
    modelFallbacks: ['gpt-oss-120b'],
    modelEnv: 'CEREBRAS_MODEL',
    baseUrl: 'https://api.cerebras.ai/v1',
    baseUrlEnv: 'CEREBRAS_BASE_URL',
    kind: 'openai-chat',
    handles: [],
  },
  {
    id: 'mistral',
    name: 'Mistral',
    keyEnv: 'MISTRAL_API_KEY',
    capabilities: ['chat'],
    defaultModel: 'mistral-small-latest',
    modelFallbacks: ['open-mistral-nemo'],
    modelEnv: 'MISTRAL_MODEL',
    baseUrl: 'https://api.mistral.ai/v1',
    baseUrlEnv: 'MISTRAL_BASE_URL',
    kind: 'openai-chat',
    handles: [],
  },
  {
    // بديل مجاني للنص ولقراءة الصور: NVIDIA بتقول «Free inference with leading models»
    // على build.nvidia.com، والموديل ده متعدد الوسائط (VL). بيتفعّل بس لما المفتاح يتحط.
    id: 'nvidia',
    name: 'NVIDIA NIM (مجاني)',
    keyEnv: 'NVIDIA_API_KEY',
    capabilities: ['chat', 'vision'],
    defaultModel: 'nvidia/nemotron-3.5-super-vl-120b-a12b',
    modelFallbacks: ['nvidia/nemotron-3.5-lightning'],
    modelEnv: 'NVIDIA_MODEL',
    baseUrl: 'https://integrate.api.nvidia.com/v1',
    baseUrlEnv: 'NVIDIA_BASE_URL',
    kind: 'openai-chat',
    handles: ['image'],
  },
  {
    // Z.ai: موديلات Flash مكتوب جنبها «Free» في صفحة أسعارهم (GLM-4.7-Flash نص،
    // GLM-4.6V-Flash رؤية). بيتفعّل بس لما المفتاح يتحط.
    id: 'zai',
    priority: 30,
    name: 'Z.ai (Flash مجاني)',
    keyEnv: 'ZAI_API_KEY',
    capabilities: ['chat', 'vision'],
    defaultModel: 'glm-4.7-flash',
    modelFallbacks: ['glm-4.6v-flash'],
    modelEnv: 'ZAI_MODEL',
    baseUrl: 'https://api.z.ai/api/paas/v4',
    baseUrlEnv: 'ZAI_BASE_URL',
    kind: 'openai-chat',
    handles: ['image'],
  },
  {
    // Deepgram: تفريغ صوتي. ٢٠٠ دولار كريدت مجاني بدون كارت (مستنداتهم).
    id: 'deepgram',
    name: 'Deepgram',
    keyEnv: 'DEEPGRAM_API_KEY',
    capabilities: ['transcribe'],
    defaultModel: 'nova-3',
    modelEnv: 'DEEPGRAM_MODEL',
    baseUrl: 'https://api.deepgram.com',
    baseUrlEnv: 'DEEPGRAM_BASE_URL',
    kind: 'deepgram',
  },
  {
    // AssemblyAI: تفريغ صوتي. طبقة مجانية ١٨٥ ساعة بدون كارت (مستنداتهم).
    id: 'assemblyai',
    name: 'AssemblyAI',
    keyEnv: 'ASSEMBLYAI_API_KEY',
    capabilities: ['transcribe'],
    defaultModel: 'best',
    modelEnv: 'ASSEMBLYAI_MODEL',
    baseUrl: 'https://api.assemblyai.com',
    baseUrlEnv: 'ASSEMBLYAI_BASE_URL',
    kind: 'assemblyai',
  },
  {
    // JSON2Video: مش مولّد فيديو بالذكاء الاصطناعي — بيركّب فيديو من مشاهد (نص/صورة).
    // ٦٠٠ كريدت مجاني بدون كارت، والفيديو عليه علامة مائية في الخطة المجانية.
    id: 'json2video',
    name: 'JSON2Video',
    keyEnv: 'J2V_API_KEY',
    capabilities: ['video'],
    defaultModel: 'v2',
    modelEnv: 'J2V_MODEL',
    baseUrl: 'https://api.json2video.com',
    baseUrlEnv: 'J2V_BASE_URL',
    kind: 'json2video',
  },
  {
    id: 'deepseek',
    name: 'DeepSeek',
    keyEnv: 'DEEPSEEK_API_KEY',
    capabilities: ['chat'],
    defaultModel: 'deepseek-flash',
    modelEnv: 'DEEPSEEK_MODEL',
    baseUrl: 'https://api.deepseek.com',
    baseUrlEnv: 'DEEPSEEK_BASE_URL',
    kind: 'openai-chat',
    handles: [],
  },
  {
    id: 'anthropic',
    name: 'Anthropic Claude',
    keyEnv: 'ANTHROPIC_API_KEY',
    capabilities: ['chat'],
    defaultModel: 'claude-sonnet-5-6',
    modelEnv: 'ANTHROPIC_MODEL',
    baseUrl: 'https://api.anthropic.com',
    baseUrlEnv: 'ANTHROPIC_BASE_URL',
    kind: 'anthropic',
    handles: [],
  },
  {
    id: 'openai',
    name: 'OpenAI',
    keyEnv: 'OPENAI_API_KEY',
    capabilities: ['chat', 'vision', 'image'],
    defaultModel: 'gpt-6-luna',
    modelEnv: 'OPENAI_MODEL',
    imageModel: 'gpt-image-2.5-flare',
    imageModelEnv: 'OPENAI_IMAGE_MODEL',
    baseUrl: 'https://api.openai.com/v1',
    baseUrlEnv: 'OPENAI_BASE_URL',
    kind: 'openai-chat',
    handles: ['image'],
  },
  {
    id: 'elevenlabs',
    name: 'ElevenLabs',
    keyEnv: 'ELEVENLABS_API_KEY',
    capabilities: ['tts'],
    defaultModel: 'eleven_v4',
    modelEnv: 'ELEVENLABS_MODEL',
    defaultVoice: '21m00Tcm4TlvDq8ikWAM',
    voiceEnv: 'ELEVENLABS_VOICE_ID',
    baseUrl: 'https://api.elevenlabs.io/v1',
    baseUrlEnv: 'ELEVENLABS_BASE_URL',
    kind: 'elevenlabs',
  },
  {
    // صور مدفوعة: 3.4 سنت للصورة (1K) على gemini-3.1-flash-lite-image.
    // مفيش نسخة مجانية من موديلات صور جوجل، فالسقف اليومي في server.js هو الحارس.
    id: 'gemini-image',
    name: 'Gemini 3.1 Flash Lite Image (مدفوع)',
    keyEnv: 'GEMINI_API_KEY',
    capabilities: ['image'],
    defaultModel: 'gemini-3.1-flash-lite-image',
    modelEnv: 'GEMINI_IMAGE_MODEL',
    baseUrl: 'https://generativelanguage.googleapis.com/v1beta',
    baseUrlEnv: 'GEMINI_BASE_URL',
    kind: 'gemini-image',
    // مفيش دفع غير لما الفلاج ده يتفتح صريح: المفتاح لوحده مش كفاية.
    enabledEnv: 'ENABLE_PAID_IMAGES',
  },
  {
    // مجاني: ١٠٠٠٠ نيورون في اليوم على خطة Workers Free، والصورة بتكلف حوالي ٥٨ نيورون
    // يعني أكتر من ١٥٠ صورة يوميًا، ومن غير علامة مائية. محتاج حساب + توكن، مش محتاج كارت.
    id: 'cloudflare-image',
    name: 'Cloudflare Workers AI (مجاني)',
    keyEnv: 'CLOUDFLARE_API_TOKEN',
    accountIdEnv: 'CLOUDFLARE_ACCOUNT_ID',
    capabilities: ['image'],
    defaultModel: '@cf/black-forest-labs/flux-1-schnell',
    modelEnv: 'CLOUDFLARE_IMAGE_MODEL',
    baseUrl: 'https://api.cloudflare.com/client/v4/accounts',
    kind: 'cloudflare-image',
  },
  {
    // مجاني بمفتاح مسجّل، بس طابوره طويل (بالآلاف) وأولوية الحساب محتاجة kudos.
    // عشان كده هو مش في سلسلة الصور السريعة (image): بيستخدم للتوليد بالدُفعة بس،
    // زي رسمات الكتب بالليل، لما الوقت مش مهم.
    id: 'stable-horde',
    name: 'Stable Horde (مجاني، للدُفعة بس)',
    keyEnv: 'STABLE_HORDE_API_KEY',
    capabilities: ['image-batch'],
    kind: 'stable-horde',
    baseUrl: 'https://stablehorde.net/api/v2',
  },
  {
    id: 'pollinations',
    name: 'Pollinations (مجاني)',
    // المفتاح بقى إلزامي على العنوان الجديد، وبيه الصورة بتطلع من غير علامة مائية.
    keyEnv: 'POLLINATIONS_API_KEY',
    capabilities: ['image'],
    kind: 'pollinations',
    baseUrl: 'https://gen.pollinations.ai',
    baseUrlEnv: 'POLLINATIONS_BASE_URL',
  },
  {
    id: 'fal',
    name: 'fal.ai',
    keyEnv: 'FAL_API_KEY',
    capabilities: ['image'],
    defaultModel: 'fal-ai/flux/schnell',
    modelEnv: 'FAL_MODEL',
    baseUrl: 'https://fal.run',
    baseUrlEnv: 'FAL_BASE_URL',
    kind: 'fal',
  },
  {
    id: 'gemini-tts',
    name: 'Gemini TTS',
    keyEnv: 'GEMINI_API_KEY',
    capabilities: ['tts'],
    defaultModel: 'gemini-2.5-flash-preview-tts',
    modelEnv: 'GEMINI_TTS_MODEL',
    baseUrl: 'https://generativelanguage.googleapis.com/v1beta',
    baseUrlEnv: 'GEMINI_BASE_URL',
    kind: 'gemini-tts',
    defaultVoice: 'Algenib',
    voiceEnv: 'GEMINI_TTS_VOICE',
  },
  {
    // احتياطي مجاني للنطق: بيشتغل على أي نص عربي من غير مفتاح ولا حصة.
    // مش بديل عن صوت Gemini في الجودة، لكنه أحسن من فيديو صامت.
    id: 'gtts',
    name: 'Google Translate TTS (مجاني، من غير مفتاح)',
    keyEnv: null,
    capabilities: ['tts'],
    kind: 'gtts',
    defaultModel: 'ar',
    modelEnv: 'GTTS_LANG',
    baseUrl: 'https://translate.google.com',
    baseUrlEnv: 'GTTS_BASE_URL',
    priority: 55,
  },
  {
    id: 'edge-tts',
    name: 'edge-tts (مجاني، من غير مفتاح)',
    keyEnv: null,
    capabilities: ['tts'],
    defaultModel: 'ar-EG-SalmaNeural',
    modelEnv: 'EDGE_TTS_VOICE',
    kind: 'edge-tts',
  },
];

// القدرات اللي الصفحة بتعرضها، وسبب قفل كل واحدة لو مقفولة.
const CAPABILITIES = [
  {
    id: 'chat',
    label: 'شات',
    hint: 'الشات مش جاهز دلوقتي.',
  },
  {
    id: 'vision',
    label: 'قراءة صور و PDF',
    hint: 'قراءة الصور والـPDF مش جاهزة دلوقتي.',
  },
  {
    id: 'transcribe',
    label: 'تفريغ صوتي',
    hint: 'التفريغ الصوتي مش جاهز دلوقتي.',
  },
  {
    id: 'tts',
    label: 'نص لصوت',
    hint: 'الصوت مش جاهز دلوقتي.',
  },
  {
    id: 'video',
    label: 'فيديو',
    hint: 'الفيديو مش جاهز دلوقتي.',
  },
  {
    id: 'image',
    label: 'توليد صور',
    hint: 'توليد الصور مش جاهز دلوقتي.',
  },
];

function readEnv(env, name, fallback) {
  if (!name) return fallback;
  const raw = env[name];
  const value = raw === undefined || raw === null ? '' : String(raw).trim();
  return value || fallback;
}

function buildRegistry(env = process.env) {
  // الأولوية بتحدد ترتيب المحاولة: الأقل رقم بيتجرب الأول.
  const ordered = PROVIDERS.slice().sort((a, b) => (a.priority || 50) - (b.priority || 50));
  return ordered.map((provider) => {
    const needsKey = Boolean(provider.keyEnv);
    // القايمة (KEY_ENV + 'S') أو المفتاح المفرد — أي واحد فيهم يكفي.
    const keys = needsKey ? keypool.keysFor(provider, env) : [];
    const key = keys[0] || '';
    // مزوّد عليه فلوس لازم فلاج صريح + مفتاح. المفتاح لوحده مش بيفتحه.
    const flagOn = provider.enabledEnv ? readEnv(env, provider.enabledEnv, '') === '1' : true;
    const accountId = provider.accountIdEnv ? readEnv(env, provider.accountIdEnv, '') : '';
    return {
      ...provider,
      key,
      accountId,
      configured: (needsKey ? Boolean(key) : true) && flagOn && (!provider.accountIdEnv || Boolean(accountId)),
      model: usableModel(readEnv(env, provider.modelEnv, provider.defaultModel), provider.defaultModel),
      modelFallbacks: (Array.isArray(provider.modelFallbacks) ? provider.modelFallbacks : []).filter((name) => !isRetiredModel(name)),
      imageModel: provider.imageModel
        ? readEnv(env, provider.imageModelEnv, provider.imageModel)
        : null,
      voice: provider.defaultVoice
        ? readEnv(env, provider.voiceEnv, provider.defaultVoice)
        : null,
      baseUrl: readEnv(env, provider.baseUrlEnv, provider.baseUrl),
    };
  });
}

// حالة كل قدرة: شغالة ولا مقفولة، ومين المزوّدين المتاحين ليها.
// موديلات اتشالت من المزوّد: لو الإعداد القديم لسه بيشاور على واحد منها، بنرجع
// للافتراضي الجديد بدل ما الشات كله يقع بـ410. (حصل فعلًا: infire-llama-3.1-8b اتشال.)
const RETIRED_MODELS = ['infire', 'deprecated'];
function isRetiredModel(name) {
  const value = String(name || '').toLowerCase();
  if (!value) return false;
  return RETIRED_MODELS.some((marker) => value.indexOf(marker) > -1);
}

function usableModel(configured, fallbackDefault) {
  const chosen = String(configured || '').trim();
  if (!chosen || isRetiredModel(chosen)) return fallbackDefault;
  return chosen;
}

function capabilityStatus(registry, { edgeTts = false } = {}) {
  return CAPABILITIES.map((capability) => {
    const usable = registry.filter((provider) => {
      if (!provider.capabilities.includes(capability.id)) return false;
      if (provider.id === 'edge-tts') return edgeTts;
      return provider.configured;
    });
    return {
      id: capability.id,
      label: capability.label,
      available: usable.length > 0,
      providers: usable.map((provider) => provider.id),
      reason: usable.length ? null : capability.hint,
    };
  });
}

// المزوّدين المناسبين لمهمة معيّنة، بالترتيب اللي هيتم التجربة بيه.
function candidatesFor(registry, capability, { attachments = [] } = {}) {
  const needsVision = attachments.length > 0;
  const usable = registry.filter((provider) => {
    if (!provider.configured) return false;
    if (!provider.capabilities.includes(capability)) return false;
    if (needsVision) {
      if (!provider.capabilities.includes('vision')) return false;
      const handles = provider.handles || [];
      const unsupported = attachments.some((file) => !handles.includes(file.kind));
      if (unsupported) return false;
    }
    return true;
  });

  // كل مفتاح في القايمة بيبقى محاولة لوحده: لما واحد يخلص حده، اللي بعده بياخد الطلب
  // على طول. المفتاح اللي في كولداون بيتشال من القايمة لحد ما يرجع.
  const expanded = [];
  for (const provider of usable) {
    const keys = keypool.keysWithState(provider);
    if (!keys.length) {
      // مزوّد من غير مفتاح (زي المزوّدين المحليين): بيفضل زي ما هو.
      expanded.push(provider);
      continue;
    }
    const ready = keys.filter((item) => !item.cooling);
    if (!ready.length) continue;
    for (const item of ready) {
      expanded.push({ ...provider, key: item.key, keyIndex: item.index });
    }
  }
  return expanded;
}

module.exports = {
  PROVIDERS,
  CAPABILITIES,
  buildRegistry,
  capabilityStatus,
  candidatesFor,
};
