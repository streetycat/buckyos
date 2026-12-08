import { spawn } from "node:child_process";
import { copyFile, mkdir, readFile, rm } from "node:fs/promises";
import { isAbsolute, join, resolve } from "node:path";
import { METADATA } from "./catalog.ts";
import { check, type Json, readJson, save } from "./core.ts";
import { type SourceFile, writeSource } from "./fixtures.ts";

export async function command(argv: string[], cwd?: string): Promise<string> {
  check(argv.length > 0, "Empty command");
  return await new Promise((ok, fail) => {
    const child = spawn(argv[0], argv.slice(1), {
      cwd,
      stdio: ["ignore", "pipe", "pipe"],
    });
    let out = "", error = "";
    child.stdout.on("data", (b) => out += String(b));
    child.stderr.on("data", (b) => error += String(b));
    child.once("error", fail);
    child.once(
      "exit",
      (code) =>
        code === 0 ? ok(out) : fail(
          new Error(
            `${argv[0]} ${argv.slice(1, 3).join(" ")} exited ${code}: ${
              error.slice(-2000)
            }`,
          ),
        ),
    );
  });
}
export class Publisher {
  constructor(readonly config: Json) {}
  async publish(files: SourceFile[]): Promise<Json> {
    const { inbox, binary, config: cloudConfig, state_dir: state } =
      this.config;
    check(
      inbox && binary && cloudConfig && state,
      "publisher needs inbox, binary, config and state_dir",
    );
    check(
      isAbsolute(inbox) && resolve(inbox) !== "/",
      "publisher.inbox must be an absolute non-root directory",
    );
    const cloud = await readJson(cloudConfig);
    check(
      resolve(cloud.inbox_dir) === resolve(inbox),
      "publisher.inbox differs from the cloud configuration inbox_dir",
    );
    const previous = await readJson(join(state, "managed.json")).catch((e) => {
      if (e.code === "ENOENT") return { files: [] };
      throw e;
    });
    const current = new Set(files.map((f) => f.relative));
    await mkdir(inbox, { recursive: true });
    await copyFile(
      join(METADATA, "feed.layout.json"),
      join(inbox, "feed.layout.json"),
    );
    // Persist the superset first: interruption halfway through can still reset
    // every managed file, including files not yet signed into a snapshot.
    await save(join(state, "managed.json"), {
      files: [...new Set([...previous.files, ...current])],
    });
    await writeSource(inbox, files);
    for (const path of previous.files as string[]) {
      check(
        !path.includes("..") && !isAbsolute(path),
        "Invalid managed source path",
      );
      if (!current.has(path)) await rm(join(inbox, path), { force: true });
    }
    const prefix = [
      ...(this.config.command_prefix ?? []),
      binary,
      "--config",
      cloudConfig,
    ];
    await command([...prefix, "lock"]);
    await command([...prefix, "validate"]);
    const output = await command([...prefix, "publish", "--allow-delete"]);
    await save(join(state, "managed.json"), { files: [...current] });
    const jwt = (await readFile(
      join(
        cloud.publish_dir,
        "aicc",
        cloud.channel ?? "stable",
        "snapshot.jwt",
      ),
      "utf8",
    )).trim();
    const claims = JSON.parse(
      Buffer.from(jwt.split(".")[1], "base64url").toString(),
    );
    check(
      claims.publisher === cloud.publisher,
      "Published snapshot identity differs from configuration",
    );
    return {
      output,
      published_at: new Date().toISOString(),
      publisher: cloud.publisher,
      claims,
    };
  }
}

export async function lock(state: string): Promise<() => Promise<void>> {
  await mkdir(state, { recursive: true });
  const path = join(state, "run.lock");
  try {
    await mkdir(path);
  } catch (e) {
    if ((e as NodeJS.ErrnoException).code === "EEXIST") {
      throw new Error(
        `Another run or interrupted run owns ${path}; inspect owner.json and use unlock --force after stopping it`,
      );
    }
    throw e;
  }
  await save(join(path, "owner.json"), {
    pid: process.pid,
    started: new Date().toISOString(),
  });
  return async () => await rm(path, { recursive: true, force: true });
}
export function sourceDiff(before: SourceFile[], after: SourceFile[]): Json[] {
  const old = new Map(before.map((f) => [`${f.kind}/${f.id}`, f.document]));
  const next = new Map(after.map((f) => [`${f.kind}/${f.id}`, f.document]));
  return [...new Set([...old.keys(), ...next.keys()])].filter((key) =>
    JSON.stringify(old.get(key)) !== JSON.stringify(next.get(key))
  )
    .map((key) => ({
      key,
      operation: !old.has(key) ? "add" : !next.has(key) ? "delete" : "update",
      before: old.get(key),
      after: next.get(key),
    }));
}
