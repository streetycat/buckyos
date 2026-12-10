import { createHash } from "node:crypto";
import { mkdir, readFile, writeFile } from "node:fs/promises";
import { join } from "node:path";

export type Json = Record<string, any>;
export const sleep = (ms: number) =>
  new Promise<void>((resolve) => setTimeout(resolve, ms));
export function check(value: unknown, message: string): asserts value {
  if (!value) throw new Error(message);
}
export const digest = (value: unknown) =>
  createHash("sha256").update(
    value instanceof Uint8Array
      ? value
      : typeof value === "string"
      ? value
      : JSON.stringify(value),
  ).digest("hex");
export async function save(path: string, value: unknown): Promise<void> {
  await mkdir(join(path, ".."), { recursive: true });
  await writeFile(path, JSON.stringify(redact(value), null, 2) + "\n");
}
export function redact(value: any): any {
  if (Array.isArray(value)) return value.map(redact);
  if (value && typeof value === "object") {
    return Object.fromEntries(
      Object.entries(value).map((
        [k, v],
      ) => [
        k,
        /^(authorization|x-api-key|api-key|password|session_token|inline_secret|cookie)$/i
            .test(k)
          ? "[REDACTED]"
          : redact(v),
      ]),
    );
  }
  return value;
}
export async function readJson(path: string): Promise<Json> {
  return JSON.parse(await readFile(path, "utf8"));
}
export async function http(
  url: string,
  init: RequestInit = {},
  timeout = 30_000,
): Promise<any> {
  const response = await fetch(url, {
    ...init,
    signal: AbortSignal.timeout(timeout),
    redirect: "error",
  });
  const text = await response.text();
  check(
    response.ok,
    `HTTP ${response.status} ${new URL(url).pathname}: ${text.slice(0, 500)}`,
  );
  return JSON.parse(text);
}
export class AiccFailure extends Error {
  readonly code?: string;
  constructor(readonly phase: string, readonly detail: Json) {
    super(`${phase}: ${JSON.stringify(detail)}`);
    this.code = detail.data?.code ?? detail.code;
  }
}
export function assertUnavailable(error: unknown): Json {
  check(error instanceof AiccFailure, `Not an AICC rejection: ${error}`);
  check(
    [
      "no_candidate_model",
      "no_provider_available",
      "unsupported_operation",
      "resource_not_permitted",
    ].includes(error.code ?? "") &&
      (error.detail.data ?? error.detail).details?.reason !== "unpriced",
    `Unexpected availability rejection: ${error}`,
  );
  return { phase: error.phase, code: error.code, detail: error.detail };
}
export function assertMissingProfile(error: unknown, profile: string): Json {
  check(
    error instanceof AiccFailure,
    `Not a provider management rejection: ${error}`,
  );
  const message = typeof error.detail === "string"
    ? error.detail
    : error.detail.message;
  check(
    typeof message === "string" &&
      message.includes(`provider profile \`${profile}\` is not registered`),
    `Unexpected activation failure: ${error}`,
  );
  return { phase: error.phase, detail: error.detail };
}
export async function terminal(
  client: { taskManager: { call(method: string, params: Json): Promise<any> } },
  value: any,
  timeout: number,
): Promise<any> {
  check(value && typeof value === "object", "Missing typed AICC response");
  if (value.status === "failed") {
    throw new AiccFailure(
      "inference",
      value.error ?? value.result?.error ?? value,
    );
  }
  if (value.status === "succeeded") return value;
  check(
    value.status === "running" && typeof value.task_id === "string",
    "Invalid running AICC response",
  );
  const deadline = Date.now() + timeout;
  while (Date.now() < deadline) {
    const raw = await client.taskManager.call("get_task", {
      task_id: value.task_id,
    });
    const task = raw.task ?? raw;
    if (task.phase === "Terminal") {
      if (task.outcome !== "Succeeded") {
        throw new AiccFailure("task", task.error ?? {});
      }
      return { ...task, provider_task_ref: value.provider_task_ref };
    }
    await sleep(200);
  }
  throw new Error(`task ${value.task_id} timed out`);
}
export class Rpc {
  beforeCall?: () => Promise<void>;
  constructor(
    readonly url: string,
    public token?: string,
    readonly timeout = 60_000,
    private seq = Date.now(),
  ) {}
  async call(method: string, params: Json = {}): Promise<any> {
    await this.beforeCall?.();
    const seq = this.seq++;
    const result = await http(this.url, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({
        method,
        params,
        sys: this.token ? [seq, this.token] : [seq],
      }),
    }, this.timeout);
    check(result.sys?.[0] === seq, `${method}: mismatched kRPC sequence`);
    if (result.error) throw new AiccFailure(method, result.error);
    check("result" in result, `${method}: missing result`);
    return result.result;
  }
}
export async function session(
  config: Json,
): Promise<
  {
    aicc: Rpc;
    taskManager: Rpc;
    systemConfig: Rpc;
    token: string;
    sessionToken: string;
    userId: string;
  }
> {
  const root = config.gateway_url.replace(/\/$/, "");
  let token = process.env[config.token_env ?? "BUCKYOS_TEST_SESSION_TOKEN"];
  if (!token) {
    const password =
      process.env[config.password_env ?? "BUCKYOS_TEST_PASSWORD"];
    check(
      password && config.username,
      "Provide a session token or username and password environment variable",
    );
    const nonce = Date.now();
    const hash = (s: string) => createHash("sha256").update(s).digest("base64");
    const login = await new Rpc(
      `${root}/kapi/control-panel`,
      undefined,
      60_000,
      nonce,
    ).call("auth.login", {
      username: config.username,
      password: hash(hash(password + config.username + ".buckyos") + nonce),
      appid: "control-panel",
      target: { kind: "system", service_id: "control-panel" },
      login_nonce: nonce,
    });
    token = login.session_token;
  }
  check(token, "Authentication returned no session token");
  const admin = process.env[config.sudo_token_env ?? "BUCKYOS_TEST_SUDO_TOKEN"];
  const clients = {
    token,
    get sessionToken() {
      return this.token;
    },
    userId: config.username ?? "",
    aicc: new Rpc(`${root}/kapi/aicc`, token),
    taskManager: new Rpc(`${root}/kapi/task-manager`, token),
    systemConfig: new Rpc(`${root}/kapi/system_config`, admin ?? token),
  };
  if (!admin && process.env[config.password_env ?? "BUCKYOS_TEST_PASSWORD"]) {
    const nonce = Date.now();
    const hash = (s: string) => createHash("sha256").update(s).digest("base64");
    const password = process
      .env[config.password_env ?? "BUCKYOS_TEST_PASSWORD"]!;
    const sudo = await new Rpc(
      `${root}/kapi/verify-hub`,
      undefined,
      60_000,
      nonce,
    ).call("sudo_by_password", {
      username: config.username,
      password: hash(hash(password + config.username + ".buckyos") + nonce),
      target: { kind: "system", service_id: "control-panel" },
      aud: "system-config",
      login_nonce: nonce,
    });
    check(sudo.session_token, "sudo_by_password returned no session token");
    clients.systemConfig.token = sudo.session_token;
  }
  let refreshed: ReturnType<typeof session> | undefined;
  const refresh = async () => {
    try {
      const expiries = [clients.aicc.token, clients.systemConfig.token].map(
        (t) => {
          try {
            return JSON.parse(
                  Buffer.from(t!.split(".")[1], "base64url").toString(),
                ).exp * 1000 || Infinity;
          } catch {
            return Infinity;
          }
        },
      );
      if (Math.min(...expiries) > Date.now() + 30_000) return;
    } catch {
      return;
    }
    check(
      process.env[config.password_env ?? "BUCKYOS_TEST_PASSWORD"],
      "Session expired; provide password for automatic renewal",
    );
    refreshed ??= session({
      ...config,
      token_env: "__CLOUD_TEST_REFRESH_NO_TOKEN",
    });
    try {
      const next = await refreshed;
      clients.token = next.token;
      clients.aicc.token = next.aicc.token;
      clients.taskManager.token = next.taskManager.token;
      clients.systemConfig.token = next.systemConfig.token;
    } finally {
      refreshed = undefined;
    }
  };
  clients.aicc.beforeCall = refresh;
  clients.taskManager.beforeCall = refresh;
  clients.systemConfig.beforeCall = refresh;
  return clients;
}
export async function until<T>(
  label: string,
  fn: () => Promise<T | undefined>,
  timeout = 30_000,
): Promise<T> {
  const end = Date.now() + timeout;
  let last: unknown;
  while (Date.now() < end) {
    try {
      const value = await fn();
      if (value !== undefined) return value;
    } catch (error) {
      last = error;
    }
    await sleep(200);
  }
  throw new Error(`${label} timed out${last ? `: ${last}` : ""}`);
}
export type Result = {
  id: string;
  status: "passed" | "failed" | "not_run";
  elapsed_ms: number;
  error?: string;
  [key: string]: any;
};
export async function reports(
  dir: string,
  results: Result[],
  extra: Json = {},
): Promise<void> {
  const report = {
    ...extra,
    results,
    passed: results.filter((x) => x.status === "passed").length,
    failed: results.filter((x) => x.status === "failed").length,
    not_run: results.filter((x) => x.status === "not_run").length,
  };
  await save(join(dir, "report.json"), report);
  const esc = (x: unknown) =>
    String(x).replaceAll("&", "&amp;").replaceAll("<", "&lt;").replaceAll(
      '"',
      "&quot;",
    );
  await writeFile(
    join(dir, "summary.html"),
    `<!doctype html><html lang="zh"><meta charset="utf-8"><title>Cloud update tests</title><style>body{font:16px system-ui;max-width:1200px;margin:2rem auto}table{border-collapse:collapse;width:100%}td,th{padding:.6rem;border:1px solid #ccc}.failed{color:#b00}</style><h1>Metadata cloud update</h1><p>Passed ${report.passed} · Failed ${report.failed} · Not run ${report.not_run}</p><table><tr><th>Case</th><th>Status</th><th>Evidence / error</th></tr>${
      results.map((r) =>
        `<tr><td><a href="cases/${encodeURIComponent(r.id)}/evidence.json">${
          esc(r.id)
        }</a></td><td class="${r.status}">${r.status}</td><td>${
          esc(r.error ?? "")
        }</td></tr>`
      ).join("")
    }</table></html>`,
  );
}
