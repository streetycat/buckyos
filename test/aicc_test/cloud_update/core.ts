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
    check(!result.error, `${method}: ${JSON.stringify(result.error)}`);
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
