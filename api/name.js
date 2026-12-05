import { createClient } from '@supabase/supabase-js';

// ===== 模型配置表：新增模型只加一条，主调用逻辑不动 =====
const modelConfigMap = {
  doubao: {
    apiMode: 'responses',
    baseURL: process.env.DOUBAO_BASE_URL || 'https://ark.cn-beijing.volces.com/api/v3',
    apiKey: process.env.DOUBAO_API_KEY,
    model: process.env.DOUBAO_MODEL || 'doubao-seed-2-1-lite-260915',
  },
  deepseek: {
    apiMode: 'chat',
    baseURL: 'https://api.deepseek.com/v1',
    apiKey: process.env.DEEPSEEK_API_KEY,
    model: 'deepseek-chat',
  },
  qwen: {
    apiMode: 'chat',
    baseURL: 'https://dashscope.aliyuncs.com/compatible-mode/v1',
    apiKey: process.env.QWEN_API_KEY,
    model: 'qwen-plus',
  },
  kimi: {
    apiMode: 'chat',
    baseURL: 'https://api.moonshot.cn/v1',
    apiKey: process.env.KIMI_API_KEY,
    model: 'moonshot-v1-8k',
  },
};

const SYSTEM_PROMPT =
  '你是专业起名助手。根据用户需求给出3组名字，每个名字后附50字以内的寓意解释，' +
  '用中文输出，格式清晰，每组占一行。';

function buildRequest(cfg, requirement) {
  const userText = `${SYSTEM_PROMPT}\n\n用户需求：${requirement}`;

  if (cfg.apiMode === 'responses') {
    return {
      url: `${cfg.baseURL}/responses`,
      body: {
        model: cfg.model,
        stream: true,
        input: [
          { role: 'user', content: [{ type: 'input_text', text: userText }] },
        ],
      },
    };
  }

  return {
    url: `${cfg.baseURL}/chat/completions`,
    body: {
      model: cfg.model,
      stream: true,
      messages: [
        { role: 'system', content: SYSTEM_PROMPT },
        { role: 'user', content: requirement },
      ],
    },
  };
}

function pickDelta(obj) {
  if (!obj) return '';
  if (typeof obj.type === 'string' && obj.type.endsWith('output_text.delta')) {
    return obj.delta || '';
  }
  return obj.choices?.[0]?.delta?.content || '';
}

export default async function handler(req, res) {
  if (req.method !== 'POST') {
    res.status(405).json({ error: '只支持 POST' });
    return;
  }

  const { requirement, model = 'doubao' } = req.body || {};
  if (!requirement || !String(requirement).trim()) {
    res.status(400).json({ error: '缺少起名需求' });
    return;
  }

  const cfg = modelConfigMap[model];
  if (!cfg || !cfg.apiKey || !cfg.model) {
    res.status(400).json({ error: `模型 ${model} 未配置密钥或模型ID` });
    return;
  }

  res.writeHead(200, {
    'Content-Type': 'text/event-stream; charset=utf-8',
    'Cache-Control': 'no-cache, no-transform',
    Connection: 'keep-alive',
  });

  const { url, body } = buildRequest(cfg, String(requirement).trim());
  let fullText = '';

  try {
    const upstream = await fetch(url, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        Authorization: `Bearer ${cfg.apiKey}`,
      },
      body: JSON.stringify(body),
    });

    if (!upstream.ok) {
      const detail = await upstream.text();
      res.write(`data: ${JSON.stringify({ error: `上游返回 ${upstream.status}: ${detail.slice(0, 300)}` })}\n\n`);
      res.end();
      return;
    }

    const decoder = new TextDecoder();
    let buffer = '';

    for await (const chunk of upstream.body) {
      buffer += decoder.decode(chunk, { stream: true });

      let idx;
      while ((idx = buffer.indexOf('\n')) >= 0) {
        const line = buffer.slice(0, idx).trim();
        buffer = buffer.slice(idx + 1);

        if (!line.startsWith('data:')) continue;
        const payload = line.slice(5).trim();
        if (!payload || payload === '[DONE]') continue;

        let json;
        try {
          json = JSON.parse(payload);
        } catch {
          continue;
        }

        if (json.type === 'error' || json.error) {
          res.write(`data: ${JSON.stringify({ error: json.error?.message || '上游流式返回错误' })}\n\n`);
          continue;
        }

        const delta = pickDelta(json);
        if (delta) {
          fullText += delta;
          res.write(`data: ${JSON.stringify({ delta })}\n\n`);
        }
      }
    }

    res.write(`data: ${JSON.stringify({ done: true })}\n\n`);
    res.end();
  } catch (err) {
    res.write(`data: ${JSON.stringify({ error: '调用失败：' + err.message })}\n\n`);
    res.end();
    return;
  }

  try {
    if (process.env.SUPABASE_URL && process.env.SUPABASE_ANON_KEY && fullText) {
      const supabase = createClient(process.env.SUPABASE_URL, process.env.SUPABASE_ANON_KEY);
      await supabase.from('name_history').insert({
        user_requirement: requirement,
        name_result: fullText,
        model_name: model,
      });
    }
  } catch (e) {
    console.error('写入 Supabase 失败：', e.message);
  }
}
