# شات عربي — نسخة المفاتيح المتعددة

صفحة شات عربية (RTL، موبايل أولًا) + سيرفر Node/Express.
كل مفتاح بيشغّل قدرة لوحده، وأي مفتاح ناقص = القدرة دي مقفولة والباقي شغال من غير أي كراش.

## التشغيل في ٣ خطوات

```bash
npm install
cp .env.example .env      # وحط المفاتيح اللي عندك بس
npm start                 # أو: node --env-file=.env server.js
```

بعدها افتح `http://localhost:3000`.

- المفاتيح بتتقرأ من `process.env` بس (أو من `.env` المحلي اللي مش بيتنشر).
- `.env` مكتوب في `.gitignore`، و`.env.example` فيه كل الأسماء فاضية.
- مفيش أي تسجيل أو دفع داخل المشروع، ومفيش أي مفتاح مكتوب في الكود.

## القدرات والمفاتيح

| المفتاح | القدرة | بيعمل إيه في المشروع | مجاني؟ | سقف المجاني | المصدر (اتأكدت منه ٢٢ ديسمبر ٢٠٢٦) |
| --- | --- | --- | --- | --- | --- |
| `GEMINI_API_KEY` | شات + صور/PDF | أول مزوّد للشات، وبيقرا الصور والـPDF | **آه، من غير كارت** | موديلات زي `gemini-helium` و`gemini-4-hydrogen`: التوكنز الداخلة والخارجة **مجانية** على Free tier. `gemini-4-carbon` و`gemini-4-neon` **مش متاحين** على المجاني. عدد الطلبات (RPM/RPD) لكل موديل مش منشور رقمه في الدوكس، بيتشاف في AI Studio → Rate limits. | [الأسعار](https://ai.google.dev/gemini-api/docs/pricing) · [الحدود](https://ai.google.dev/gemini-api/docs/rate-limits) · [الموديلات](https://ai.google.dev/gemini-api/docs/models) |
| `GROQ_API_KEY` | تفريغ صوتي | Whisper: بيحوّل أي تسجيل لنص | **آه** | `whisper-large-v3-turbo`: 10 طلبات/دقيقة، 100 طلب/يوم، 1,800 ثانية صوت/ساعة، 7,200 ثانية صوت/يوم (ساعتين). الدوكس بتحط الجدول ده كـ«حدود أساسية» والحدود الفعلية لحسابك بتظهر في صفحة Limits. | [Groq rate limits](https://console.groq.com/docs/rate-limits) |
| `OPENROUTER_API_KEY` | شات | وسيط موديلات، أول fallback بعد Gemini | **آه** (موديلات `:free`) | 20 طلب/دقيقة، و**50 طلب/يوم** لو مشترتش رصيد، و**1,000 طلب/يوم** لو شحنت 10 كريدت على الأقل. | [OpenRouter limits](https://openrouter.ai/docs/api-reference/limits) · [الأسعار](https://openrouter.ai/pricing) |
| `DEEPSEEK_API_KEY` | شات تحليل/أرقام | مزوّد شات في سلسلة الـfallback | **لأ — مدفوع** | مفيش طبقة مجانية على صفحة الأسعار، الدفع بالتوكن (`deepseek-flash` / `deepseek-v4-pro`). | [DeepSeek pricing](https://api-docs.deepseek.com/quick_start/pricing) |
| `ANTHROPIC_API_KEY` | كتابة وتحليل | مزوّد شات في سلسلة الـfallback | **لأ — مدفوع** | مفيش طبقة مجانية معلنة؛ الحساب الجديد بيبدأ بحدود صغيرة (Evaluation) وبعدين Start/Build/Scale، والفاتورة بالاستخدام. | [Claude rate limits](https://platform.claude.com/docs/en/api/rate-limits) |
| `OPENAI_API_KEY` | شات + صور | مزوّد شات + بديل لتوليد الصور | **لأ — مدفوع** | مفيش طبقة مجانية للـAPI، الأسعار لكل 1M توكن. | [OpenAI pricing](https://platform.openai.com/docs/pricing) |
| `ELEVENLABS_API_KEY` | نص لصوت | بيقرا رد المساعد بصوت | **آه (خطة Free)** | **10,000 حرف شهريًا** على v4 (حوالي 10 دقايق)، و20,000 على موديلات Turbo. أصوات Voice Library مش متاحة على المجاني. | [ElevenLabs pricing](https://elevenlabs.io/pricing/api) |
| `FAL_API_KEY` | صور (وفيديو) | توليد صور، وهو الأول في الترتيب | **لأ — رصيد مدفوع** | بتشتري كريدت (من $10)، والكوبونات المجانية متغيرة ومش مضمونة. | [Credits FAQ](https://fal.ai/credits-faq) · [fal pricing](https://fal.ai/pricing) |
| — (edge-tts) | نص لصوت | صوت مجاني من غير أي مفتاح | **آه، من غير مفتاح** | مجاني بالكامل. ملاحظة: مش API رسمي، بيستخدم خدمة القراءة الصوتية بتاعة Microsoft Edge، ومحتاج بايثون على السيرفر، وممكن يتوقف في أي وقت. | [edge-tts](https://github.com/rany2/edge-tts) |

### الخلاصة لو مش هتدفع

شغّل بـ **Gemini + Groq + OpenRouter** = شات، قراءة صور وPDF، وتفريغ صوتي، كله مجاني.
عايز صوت كمان؟ **edge-tts** مجاني (بس محتاج `pip install edge-tts` على السيرفر) أو خطة ElevenLabs المجانية 10 آلاف حرف شهريًا.
المدفوع (DeepSeek / Anthropic / OpenAI / fal) سايبه متسجّل وجاهز: أول ما تحط مفتاحه بيشتغل لوحده من غير ما تلمس كود.

> السقوف فوق من الصفحات الرسمية يوم **٢٢ ديسمبر ٢٠٢٦**. الشركات بتغيّر أرقامها، فلو حاجة اتغيرت ارجع للينك في العمود الأخير.

## إزاي بيشتغل النظام

```
المفتاح موجود؟
  ├─ آه  → القدرة شغالة، والصفحة بتوريها أخضر
  └─ لأ  → القدرة مقفولة، والصفحة بتوريها رمادي + سبب القفل بالعربي
```

- **سجل مزوّدين** في `providers.js`: لكل مزوّد الاسم، متغير المفتاح، القدرات، الموديل الافتراضي، وعنوان الـAPI (كلها قابلة للتغيير من env).
- **الترتيب** في `CAPABILITY_ORDER`: الشات Gemini → OpenRouter → DeepSeek → Anthropic → OpenAI، والصور fal → OpenAI، والصوت ElevenLabs → edge-tts.
- **fallback**: لو مزوّد فشل (خطأ، مفتاح غلط، رد فاضي، أو رد مش JSON) السيرفر بيكمّل على اللي بعده، وبيرجّع في الرد قايمة `attempts` بتقول مين فشل وليه.
- لو كل المزوّدين فشلوا: رسالة عربية واضحة، مفيش كراش.

## المسارات

| المسار | بياخد | بيرجّع |
| --- | --- | --- |
| `GET /api/capabilities` | — | حالة كل قدرة، والمزوّدين المتاحين (من غير أي مفتاح) |
| `POST /api/chat` | `{ messages: [{role, content}], attachments: [{name, mimeType, data}] }` | `{ reply, provider, model, attempts }` |
| `POST /api/transcribe` | `{ audio: base64, mimeType, language }` | `{ text, provider, model }` |
| `POST /api/tts` | `{ text, voice? }` | `{ audio: base64, mimeType, provider }` |
| `POST /api/image` | `{ prompt }` | `{ image: url أو dataURL, provider }` |
| `GET /api/health` | — | `{ ok, providers, edgeTts }` |

`data` في المرفقات base64 من غير المقدمة (`data:image/png;base64,` بتتشال).
أقصى ٣ مرفقات في الرسالة، وأقصى ٨ ميجا للملف.

## الصفحة

- شات عربي RTL، موبايل أولًا، والمحادثة بتفضل بعد الريفريش (localStorage).
- شريط قدرات فوق: كل قدرة بنقطة خضرا (شغالة) أو رمادي (مقفولة)، والضغط عليها بيقول السبب.
- تحت كل رد اسم المزوّد اللي رد فعلًا + زرار «اسمع» لتحويل الرد لصوت.
- 📎 صورة أو PDF (لـGemini/OpenAI)، 🎙 تسجيل صوتي يتحوّل نص، وصور توليد من زرار الصور.
- أي خطأ بيظهر في فقاعة حمرا بالعربي، ومعاه سبب كل مزوّد فشل.

## الاختبار

```bash
npm test
```

بيشغّل سيرفر وهمي لكل المزوّدين (من غير أي مفتاح حقيقي) وبيتأكد من ٢٢ حالة:

- من غير أي مفتاح: الصفحة بتفتح، كل القدرات مقفولة، وكل مسار بيرجّع رسالة عربية (503) من غير كراش.
- بكل المفاتيح: الخمس قدرات شغالة، والشات بيرد من Gemini، والصورة بتوصله كـinline_data، والتفريغ والصوت والصور بيرجعوا نتايج.
- fallback: Gemini بيرجع 500 → OpenRouter بيرد. Gemini بيرجع رد مش JSON → OpenRouter بيرد. fal فشل → OpenAI.
- كل المزوّدين فشلوا → 502 ورسالة عربية + ٥ محاولات مسجّلة.
- مفتاح OpenAI لوحده: صورة شغالة، PDF بيقول رسالة واضحة إنه محتاج Gemini.
- المفاتيح مش بتظهر في أي رد.

## إضافة مزوّد جديد

ضيف سطر في `PROVIDERS` جوه `providers.js`:

```js
{
  id: 'myservice',
  name: 'My Service',
  keyEnv: 'MYSERVICE_API_KEY',
  capabilities: ['chat'],        // أو: vision / transcribe / tts / image
  defaultModel: 'model-name',
  baseUrl: 'https://api.example.com/v1',
  baseUrlEnv: 'MYSERVICE_BASE_URL',
  kind: 'openai-chat',           // لو بيستخدم صيغة OpenAI
}
```

ولو ليه صيغة مختلفة، ضيف دالة في `lib/adapters.js` واختارها من `kind`.
