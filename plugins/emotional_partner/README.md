# 情感陪伴 AI 回复插件

## 配置

1. 在情感陪伴管理后端通过 `POST /api/v1/ai-channels/tg/devices` 绑定已发布的系统 Agent（使用管理端登录会话，body 为 `{"agentId":"你的 Agent ID"}`），取得返回的 `data.machineCode`。
2. 在 TG-SignPulse 的「扩展插件」中确认 `emotional_partner` 已加载并启用。
3. 创建关键词监听任务，选择希望接入 AI 的私聊，匹配方式为「任意消息」、推送通道为「继续执行」，启用忽略自身消息。
4. 添加自定义插件动作 `99`，选择 `emotional_partner`，填入以下参数：

   | 参数 | 说明 |
   | --- | --- |
   | `baseUrl` | 情感陪伴后端根地址，例如 `https://ai.example.com`，不含 API 路径 |
   | `machineCode` | 上一步后端所生成的机器码 |

5. 保持后续动作的目标为原会话，设置 `KEYWORD_MONITOR_CONTINUE_ACTION_TIMEOUT=120`（秒）并重启 TG-SignPulse，以便等待 AI 生成回复。反向代理超时也应覆盖生成时间。

插件只转发来自其他人、属于原会话的私聊文本，并以纯文本发送后端返回的回复；自身消息、机器人、群聊和无文本消息会被忽略。AI 记忆、模型及人设均由后端的 Agent 管理。不需要额外配置 Bot Token 或在 TG-SignPulse 配置 AI 模型。后端返回空回复时（主动沉默、黑名单或重复消息）视为成功处理，不向 Telegram 发送消息；HTTP 502 表示模型处理失败，请查看情感陪伴后端 AI 模型配置和日志。

请仅监听已同意使用 AI 回复的会话。消息内容会传至配置的后端，请使用可信地址（生产推荐 HTTPS）。机器码为访问凭证，每个账号应单独绑定；不要向别人分享任务配置或备份中的机器码。
