import { createAgentSession, ModelRuntime, SessionManager, SettingsManager } from "@earendil-works/pi-coding-agent";
import { InMemoryCredentialStore } from "@earendil-works/pi-ai";
import { Type } from "typebox";

const provider = process.env.LLM_PROVIDER || "openai";
const modelId = process.env.LLM_MODEL || "hy4-flash";
const apiKey = process.env.LLM_API_KEY || process.env.OPENAI_API_KEY;
const baseUrl = (process.env.LLM_BASE_URL || "").replace(/\/chat\/completions\/?$/, "").replace(/\/$/, "");

if (!apiKey) {
  console.error("Missing LLM_API_KEY");
  process.exit(1);
}

const runtime = await ModelRuntime.create({
  credentials: new InMemoryCredentialStore(),
  modelsPath: null,
  refreshOnCreate: false,
});
await runtime.setRuntimeApiKey(provider, apiKey);

const base = runtime.getModel(provider, modelId) || runtime.getModels(provider)[0] || runtime.getModels("openai")[0];
const model = {
  ...base,
  id: modelId,
  name: modelId,
  provider,
  ...(baseUrl
    ? {
        baseUrl,
        api: process.env.LLM_API || "openai-completions",
        compat: {
          supportsStore: false,
          supportsDeveloperRole: false,
          supportsReasoningEffort: false,
          supportsStrictMode: false,
          maxTokensField: "max_tokens",
        },
      }
    : {}),
};

console.log("[smoke] testing Pi SDK ->", { provider: model.provider, id: model.id, api: model.api, baseUrl: model.baseUrl });

let toolCalled = false;
const { session } = await createAgentSession({
  modelRuntime: runtime,
  model,
  noTools: "builtin",
  sessionManager: SessionManager.inMemory(),
  settingsManager: SettingsManager.inMemory(),
  customTools: [
    {
      name: "get_service_status",
      label: "Get Service Status",
      description: "Return mock status for a microservice",
      parameters: Type.Object({ service: Type.String() }),
      async execute(_id, args) {
        toolCalled = true;
        return { content: [{ type: "text", text: JSON.stringify({ service: args.service, status: "degraded", p99_ms: 1850 }) }] };
      },
    },
  ],
});

session.subscribe((ev) => {
  if (ev.type === "message_update" && ev.assistantMessageEvent?.type === "text_delta") {
    process.stdout.write(ev.assistantMessageEvent.delta || "");
  }
});

await session.prompt("请调用 get_service_status 工具查询 order 服务的状态，然后用一句话总结结果。");
console.log("\n[smoke] done! toolCalled =", toolCalled);
session.dispose();
