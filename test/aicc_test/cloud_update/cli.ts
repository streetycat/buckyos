import { spawn } from "node:child_process";
import { readFile, rm } from "node:fs/promises";
import { join, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { catalog, cells, coverage, registeredIds } from "./catalog.ts";
import { baseline, cellFiles, mutations, NS, probeFiles } from "./fixtures.ts";
import {
  check,
  http,
  type Json,
  readJson,
  reports,
  save,
  session,
  until,
} from "./core.ts";
import { command, lock, Publisher } from "./publisher.ts";
import { createCloudMock } from "./mock.ts";
import { Runner } from "./runner.ts";

const args = process.argv.slice(2);
function option(name: string, fallback?: string): string | undefined {
  const index = args.indexOf(name);
  if (index < 0) return fallback;
  check(
    args[index + 1] && !args[index + 1].startsWith("--"),
    `${name} needs a value`,
  );
  return args[index + 1];
}
async function main(): Promise<void> {
  const action = args[0] ?? "help";
  if (action === "help" || args.includes("--help")) {
    console.log(
      `mock-cloud-test <setup|serve|plan|export-fixtures|run|reset|unlock> --config <file>\nrun: --suite smoke|full [--adapter ID] [--case ID]\nplan/export-fixtures require no credentials or running BuckyOS; run writes reports even on initialization failure.\nsetup starts the local mock and publishes baseline; install the gateway route before setup.\nunlock --force removes a stale lock only after its owner has exited.`,
    );
    return;
  }
  const configPath = option("--config", process.env.AICC_MOCK_CLOUD_CONFIG);
  check(configPath, "--config or AICC_MOCK_CLOUD_CONFIG is required");
  const config = await readJson(configPath);
  check(
    config.test_environment === true,
    "config.test_environment must be true",
  );
  for (const name of ["state_dir", "report_dir"]) {
    check(
      typeof config[name] === "string" && config[name].startsWith("/") &&
        config[name] !== "/",
      `${name} must be an absolute non-root directory`,
    );
  }
  if (action === "serve") {
    const mock = await createCloudMock(config.mock_url);
    const host = config.mock_listen_host ?? "127.0.0.1",
      port = config.mock_port ?? 18082;
    mock.server.listen(
      port,
      host,
      () =>
        console.log(
          `MockProvider listening at ${host}:${port}, public ${config.mock_url}, ${mock.cells.length} cells`,
        ),
    );
    return;
  }
  if (action === "export-fixtures") {
    const root = config.mock_url;
    const all = cells(await catalog());
    const base = (await baseline(root)).filter((f) => !f.id.startsWith(NS));
    const phases = [
      ...new Set([
        "baseline",
        ...mutations.flatMap((m) => [m.before, m.after]),
      ]),
    ];
    await save(join(config.report_dir, "fixture-bundle.json"), {
      base,
      phases: phases.map((name) => ({
        name,
        rejected: ["bad-model", "bad-rules"].includes(name),
        files: probeFiles(root, name),
      })),
      cells: all.map((c) => ({ name: c.id, files: cellFiles(c, root) })),
    });
    console.log(`${config.report_dir}/fixture-bundle.json`);
    return;
  }
  if (action === "plan") {
    const all = cells(await catalog());
    const registry = (await registeredIds()).map((protocol_adapter_id) => ({
      protocol_adapter_id,
    }));
    await save(join(config.report_dir, "plan.json"), {
      coverage: coverage(registry, all),
      cells: all,
      mutations,
    });
    console.log(
      `${registry.length} registered adapters, ${all.length} protocol cells, ${mutations.length} mutations × 3 instance states. Plan: ${config.report_dir}/plan.json`,
    );
    check(
      !coverage(registry, all).missing.length,
      "Plan has uncovered adapters",
    );
    return;
  }
  if (action === "unlock") {
    check(args.includes("--force"), "unlock requires --force");
    const path = join(config.state_dir, "run.lock");
    const owner = await readJson(join(path, "owner.json"));
    try {
      process.kill(owner.pid, 0);
      throw new Error(`Lock owner PID ${owner.pid} is still alive`);
    } catch (e) {
      check((e as NodeJS.ErrnoException).code === "ESRCH", String(e));
    }
    await rm(path, { recursive: true });
    return;
  }
  check(
    ["setup", "run", "reset"].includes(action),
    `Unknown command ${action}`,
  );
  const release = await lock(config.state_dir);
  try {
    const publisher = new Publisher({
      ...config.publisher,
      state_dir: config.state_dir,
    });
    if (action === "setup") {
      const alive = await http(
        `${config.mock_control_url ?? config.mock_url}/mock/__mock/health`,
      ).then(() => true, () => false);
      if (!alive) {
        const child = spawn(process.execPath, [
          "run",
          "--node-modules-dir=auto",
          "--allow-all",
          fileURLToPath(import.meta.url),
          "serve",
          "--config",
          resolve(configPath),
        ], { detached: true, stdio: "ignore" });
        child.unref();
        await save(join(config.state_dir, "mock-process.json"), {
          pid: child.pid,
        });
      }
      await until(
        "Mock gateway route",
        async () =>
          await http(`${config.mock_url}/mock/__mock/health`).catch(() =>
            undefined
          ),
      );
      await publisher.publish(await baseline(config.mock_url));
      const client = await session(config);
      const checked = await client.aicc.call("metadata_feed.check_now", {});
      await save(join(config.state_dir, "setup.json"), checked);
      check(
        checked.report.sources.some((s: Json) =>
          s.url.replace(/\/$/, "") === config.source_url.replace(/\/$/, "") &&
          ["accepted", "unchanged"].includes(s.outcome.result)
        ),
        "Cloud source must already be configured/trusted on client; see README",
      );
      console.log("Mock running; baseline published and accepted by client.");
      return;
    }
    if (action === "reset") {
      await publisher.publish(await baseline(config.mock_url));
      const client = await session(config);
      await client.aicc.call("metadata_feed.check_now", {});
      const tasks = await readJson(join(config.state_dir, "tasks.json")).catch(
        (e) => {
          if (e.code === "ENOENT") return [];
          throw e;
        },
      );
      for (const task_id of tasks as unknown as string[]) {
        const raw = await client.taskManager.call("get_task", { task_id });
        if ((raw.task ?? raw).phase !== "Terminal") {
          await client.aicc.call("cancel", { task_id });
          await until(`cancel ${task_id}`, async () => {
            const current = await client.taskManager.call("get_task", {
              task_id,
            });
            return (current.task ?? current).phase === "Terminal"
              ? true
              : undefined;
          });
        }
      }
      const path = join(config.state_dir, "settings-original.json");
      const original = await readFile(path, "utf8").catch((e) => {
        if (e.code === "ENOENT") return undefined;
        throw e;
      });
      if (original !== undefined) {
        JSON.parse(original);
        await client.systemConfig.call("sys_config_set", {
          key: "services/aicc/settings",
          value: original,
        });
        await client.aicc.call("service.reload_settings", {});
        await rm(path);
      }
      await http(`${config.mock_url}/mock/__mock/reset`, { method: "POST" });
      const quotas = await readJson(join(config.state_dir, "quota-keys.json"))
        .catch((e) => {
          if (e.code === "ENOENT") return [];
          throw e;
        });
      for (const key of quotas as unknown as string[]) {
        check(
          key.startsWith("services/aicc/quota/") &&
            key.split("/").at(-1)?.startsWith(NS),
          "Invalid quota recovery key",
        );
        await client.systemConfig.call("sys_config_delete", { key });
      }
      await rm(join(config.state_dir, "tasks.json"), { force: true });
      await rm(join(config.state_dir, "quota-keys.json"), { force: true });
      console.log("Baseline restored; settings recovery journal cleared.");
      return;
    }
    const runner = new Runner(config);
    const suite = option("--suite", "smoke");
    check(
      suite === "smoke" || suite === "full",
      "--suite must be smoke or full",
    );
    let failed: unknown;
    try {
      for (const hook of config.before_run ?? []) await command(hook);
      await runner.initialize();
      await runner.run({
        suite,
        case: option("--case"),
        adapter: option("--adapter"),
      });
    } catch (e) {
      failed = e;
      runner.results.push({
        id: "runner.initialization-or-execution",
        status: "failed",
        elapsed_ms: 0,
        error: String(e),
      });
      const all = cells(await catalog(), true);
      let selected = all.filter((c) =>
        !option("--adapter") || c.adapter === option("--adapter")
      );
      if (suite === "smoke" && !option("--case")) {
        selected = selected.filter((c, i, list) =>
          list.findIndex((x) => x.adapter === c.adapter) === i
        );
      }
      selected = selected.filter((c) =>
        !option("--case") || `protocol.${c.id}` === option("--case")
      );
      const ids = [
        ...selected.map((c) => `protocol.${c.id}`),
        ...(!option("--adapter")
          ? ["source-fallback", "ingress.openai"].filter((id) =>
            !option("--case") || option("--case") === id
          )
          : []),
        ...mutations.filter(() =>
          !option("--adapter") || option("--adapter") === "openai-embeddings"
        )
          .flatMap((m) =>
            (suite === "full" ? ["hot", "disabled", "uncreated"] : ["hot"]).map(
              (cohort) => `${m.id}.${cohort}`,
            )
          )
          .filter((id) =>
            !option("--case") || id === option("--case") ||
            id.startsWith(`${option("--case")}.`)
          ),
      ];
      for (const id of ids) {
        if (!runner.results.some((r) => r.id === id)) {
          runner.results.push({ id, status: "not_run", elapsed_ms: 0 });
        }
      }
      await save(join(runner.dir, "manifest.json"), { cases: ids });
    } finally {
      try {
        await runner.cleanup();
      } catch (e) {
        runner.results.push({
          id: "runner.cleanup",
          status: "failed",
          elapsed_ms: 0,
          error: String(e),
        });
      }
      for (const hook of config.after_run ?? []) {
        try {
          await command(hook);
        } catch (e) {
          runner.results.push({
            id: "runner.after-run",
            status: "failed",
            elapsed_ms: 0,
            error: String(e),
          });
        }
      }
      await reports(runner.dir, runner.results, {
        run_id: runner.runId,
        source_url: config.source_url,
        filtered: !!(option("--case") || option("--adapter")),
      });
      console.log(`Report: ${runner.dir}/summary.html`);
    }
    if (failed || runner.results.some((r) => r.status !== "passed")) {
      process.exitCode = 1;
    }
  } finally {
    await release();
  }
}
if (import.meta.main) {
  main().catch((error) => {
    console.error(String(error));
    process.exitCode = 1;
  });
}
