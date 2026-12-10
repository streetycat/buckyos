#!/usr/bin/env python3
"""Install the LAN MockProvider unit and an idempotent BuckyOS Gateway route.

Run on the test server, using `uv run --with pyyaml`. Never contains credentials.
"""
import argparse
import json
import os
from pathlib import Path
import pwd
import re
import shutil
import subprocess
import tempfile
from urllib.parse import urlsplit


def gateway_patch(document, host, port):
    block = document.setdefault("servers", {}).setdefault("node_gateway", {}).setdefault(
        "hook_point", {}).setdefault("main", {}).setdefault("blocks", {}).setdefault(
            "default", {"priority": 1})
    begin, end = "# BEGIN AICC MOCK CLOUD", "# END AICC MOCK CLOUD"
    text = block.get("block", "")
    if begin in text:
        left, rest = text.split(begin, 1)
        _, right = rest.split(end, 1)
        text = left + right.lstrip("\n")
    paths = ["/mock/*", "/v1/t2a_v2", "/v1/speech_to_text", "/v1/image_generation",
             "/v1/music_generation", "/v1/video_generation", "/v1/query/video_generation",
             "/v1/files/retrieve", "/v2/video_generation*", "/v2/query/video_generation/*"]
    route = f'{begin}\nif eq $REQ.host "{host}" then\n'
    for path in paths:
        route += (f'  if match $REQ.path "{path}" then\n'
                  f'    return --from chain "forward http://127.0.0.1:{port}";\n'
                  '  end\n')
    route += f'end\n{end}\n'
    block["block"] = route + text
    return document


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", required=True, type=Path)
    parser.add_argument("--user", required=True)
    parser.add_argument("--deno", default=shutil.which("deno"))
    parser.add_argument("--post-gateway", type=Path, default=Path("/opt/buckyos/etc/post_gateway.yaml"))
    parser.add_argument("--unit-dir", type=Path, default=Path("/etc/systemd/system"))
    parser.add_argument("--restart-command", nargs="+", help="Command that reloads gateway configuration, e.g. systemctl restart buckyos")
    parser.add_argument("--start", action="store_true")
    args = parser.parse_args()
    import yaml
    config = json.loads(args.config.read_text())
    if config.get("test_environment") is not True:
        parser.error("config.test_environment must be true")
    parsed = urlsplit(config["mock_url"])
    if parsed.scheme != "http" or not parsed.hostname or not re.fullmatch(r"[A-Za-z0-9.-]+", parsed.hostname) or parsed.username or parsed.path not in ("", "/") or parsed.query:
        parser.error("mock_url must be an HTTP origin with a valid hostname")
    if not args.deno or not Path(args.deno).is_file():
        parser.error("--deno must name the installed Deno executable")
    port = config.get("mock_port", 18082)
    if not isinstance(port, int) or not 1 <= port <= 65535:
        parser.error("invalid mock_port")
    account = pwd.getpwnam(args.user)
    for name in ["state_dir", "report_dir"]:
        path = Path(config[name])
        if not path.is_absolute() or path == Path("/"):
            parser.error(f"invalid {name}")
        path.mkdir(parents=True, exist_ok=True, mode=0o700)
        os.chown(path, account.pw_uid, account.pw_gid)
    repo = Path(__file__).resolve().parents[2]
    document = yaml.safe_load(args.post_gateway.read_text()) if args.post_gateway.exists() else {}
    updated = yaml.safe_dump(gateway_patch(document, parsed.hostname, port), sort_keys=False)
    args.post_gateway.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile("w", dir=args.post_gateway.parent, delete=False) as tmp:
        tmp.write(updated)
    os.chmod(tmp.name, 0o644)
    os.replace(tmp.name, args.post_gateway)
    # systemd's quoted arguments preserve spaces without invoking a shell.
    def quote(value):
        return '"' + str(value).replace("%", "%%").replace("\\", "\\\\").replace('"', '\\"') + '"'
    argv = [args.deno, "run", "--node-modules-dir=auto", "--allow-net", "--allow-read", "--allow-write", "--allow-env", "--allow-run",
            repo / "test/aicc_test/cloud_update/cli.ts", "serve", "--config", args.config.resolve()]
    unit = ("[Unit]\nDescription=AICC MockProvider cloud-update test server\nAfter=network.target\n\n[Service]\n"
            f"User={args.user}\nWorkingDirectory={quote(repo)}\nExecStart={' '.join(map(quote, argv))}\n"
            "Restart=on-failure\nRestartSec=2\nUMask=0077\n\n[Install]\nWantedBy=multi-user.target\n")
    args.unit_dir.mkdir(parents=True, exist_ok=True)
    (args.unit_dir / "aicc-mock-cloud.service").write_text(unit)
    if args.start:
        subprocess.run(["systemctl", "daemon-reload"], check=True)
        subprocess.run(["systemctl", "enable", "--now", "aicc-mock-cloud.service"], check=True)
    if args.restart_command:
        subprocess.run(args.restart_command, check=True)
    print("Installed aicc-mock-cloud.service and Mock/native endpoint gateway routes.")
    if not args.restart_command:
        print("Reload the gateway before running mock-cloud-test setup.")


if __name__ == "__main__":
    main()
