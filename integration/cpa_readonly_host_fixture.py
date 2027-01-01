#!/usr/bin/env python3
"""Local-only CPA management contract check. Never sends an inference or
credential mutation. Supply official checksum-verified plugin-capable hosts,
a locally built scheduler and companion plugins. All credential data is inert.
"""
import argparse
import concurrent.futures
import http.client
import json
import os
from pathlib import Path
import shutil
import socket
import subprocess
import tempfile
import time

KEY = "synthetic-local-inventory-fixture-key"
PREFIX = "/v0/management/plugins/codex-quota-scheduler"
PLUGIN_IDS = ("codex-agent-identity", "codex-quota-scheduler", "keeper")


def run_case(version, host, mode, args):
    with tempfile.TemporaryDirectory(prefix="cpa-readonly-fixture-") as directory:
        root = Path(directory)
        for child in ("plugins", "auths", "home"):
            (root / child).mkdir(mode=0o700)
        for filename, src in zip(PLUGIN_IDS, (args.identity, args.scheduler, args.keeper)):
            shutil.copyfile(src, root / "plugins" / (filename + ".so"))
        (root / "auths" / "fixture.json").write_text(
            '{"type":"synthetic-fixture","disabled":true,"note":"inert fixture only"}'
        )
        key_file = root / "key"
        key_file.write_text(KEY)
        key_file.chmod(0o600)
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            port = sock.getsockname()[1]
        path = (
            "/v8/management/credentials"
            if mode == "v8"
            else "/v0/management/api-call"
        )
        state_path = root / "scheduler-state.json"
        # JSON is valid YAML. No provider tokens, session data, real account,
        # or routable upstream are present. Disable discovery and auto-updates.
        config = {
            "host": "127.0.0.1",
            "port": port,
            "remote-management": {
                "allow-remote": False,
                "secret-key": KEY,
                "disable-control-panel": True,
                "disable-auto-update-panel": True,
            },
            "auth-dir": str(root / "auths"),
            "api-keys": ["synthetic-local-client-key"],
            "debug": False,
            "usage-statistics-enabled": False,
            "logging-to-file": False,
            "plugins": {
                "enabled": True,
                "dir": str(root / "plugins"),
                "configs": {
                    "codex-quota-scheduler": {
                        "enabled": True,
                        "cpa_management_url": f"http://127.0.0.1:{port}{path}",
                        "cpa_management_key_file": str(key_file),
                        "state_path": str(state_path),
                        "refresh_interval": "2s",
                        "warmup_enabled": False,
                        "quota_probe_on_demand": False,
                        "quota_url": "http://127.0.0.1:1/fixture-unreachable",
                        "auth_expiry_auto_repair": False,
                        "reset_credits_auto_use": False,
                    },
                    "keeper": {"enabled": True, "keeper_url": "http://127.0.0.1:1/"},
                    "codex-agent-identity": {"enabled": True},
                },
            },
            "server": {"discovery": {"enabled": False}},
        }
        cfg = root / "fixture.yaml"
        cfg.write_text(json.dumps(config))
        env = {
            "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
            "HOME": str(root / "home"),
            "LANG": "C.UTF-8",
            "HTTP_PROXY": "http://127.0.0.1:1",
            "HTTPS_PROXY": "http://127.0.0.1:1",
            "ALL_PROXY": "http://127.0.0.1:1",
            "NO_PROXY": "localhost,127.0.0.1,::1",
            "GOPROXY": "off",
        }

        def get(route, authorized=True):
            conn = http.client.HTTPConnection("127.0.0.1", port, timeout=4)
            try:
                headers = {"Authorization": "Bearer " + KEY} if authorized else {}
                conn.request("GET", route, headers=headers)
                response = conn.getresponse()
                body = response.read(4 << 20)
                return response.status, body
            finally:
                conn.close()

        log_path = root / "host.log"
        with log_path.open("wb") as log:
            proc = subprocess.Popen(
                [str(host), "-config", str(cfg), "-local-model"],
                cwd=root,
                env=env,
                stdout=log,
                stderr=subprocess.STDOUT,
            )
            try:
                deadline = time.monotonic() + 50
                status = {}
                route = PREFIX + "/scheduler-status"
                while time.monotonic() < deadline:
                    if proc.poll() is not None:
                        raise RuntimeError("host stopped")
                    try:
                        code, body = get(route)
                        if code == 200:
                            status = json.loads(body)
                            if mode == "v8":
                                if status.get("cpa_inventory_diagnostic", {}).get("status") == "ok":
                                    break
                            elif status.get("generation_active") is True and status.get("refreshes", 0) > 0:
                                break
                    except (OSError, http.client.HTTPException, ValueError):
                        pass
                    time.sleep(0.4)
                else:
                    raise RuntimeError(
                        "diagnostic/legacy refresh did not become healthy: "
                        + str({k: status.get(k) for k in (
                            "cpa_management_mode", "cpa_inventory_diagnostic", "generation_active", "refreshes", "last_error"
                        )})
                    )
                health_routes = {route: get(route, False)[0] for route in ("/healthz", "/readyz")}
                assert health_routes["/healthz"] == 200
                print(json.dumps({"host":version,"mode":mode,"standalone_health_routes":health_routes}),flush=True)
                assert get(PREFIX + "/settings")[0] == get(PREFIX + "/bans")[0] == 200
                for companion in ("keeper", "codex-agent-identity"):
                    assert get(f"/v0/resource/plugins/{companion}/open")[0] == 200
                assert get("/v8/management/credentials", False)[0] == 401
                v8_code, v8_body = get("/v8/management/credentials")
                assert v8_code == 200
                rows = json.loads(v8_body)["files"]
                assert any(row.get("name") == "fixture.json" or row.get("id") == "fixture.json" for row in rows)
                v0_code, _ = get("/v0/management/auth-files")
                assert v0_code == (404 if version == "8.2.0" else 200)
                assert status.get("quota_refresh_requests", 0) == 0
                if mode == "v8":
                    assert status["cpa_management_mode"] == "v8_readonly_diagnostic"
                    assert status["cpa_inventory_diagnostic"]["count"] == len(rows)
                    assert status.get("generation_active") is False
                    assert status.get("last_error") == "cpa_v8_readonly_unsupported"
                    assert not list(root.glob("scheduler-state.json*"))
                # Only report verified booleans/counts; no response rows, secret,
                # credentials, account identifiers or raw host logs.
                result = {
                    "host": version, "mode": mode, "v0_inventory": v0_code,
                    "v8_inventory": v8_code, "inert_metadata_count": len(rows),
                    "anonymous_v8": 401, "quota_requests": 0,
                    "standalone_health_routes": health_routes,
                    "read_only_state_unchanged": mode == "v8",
                    "companion_resources": 2,
                }
            finally:
                proc.terminate()
                try:
                    proc.wait(timeout=8)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait(timeout=5)
        text = log_path.read_text(errors="replace")
        assert all(
            f"plugin registered plugin_id={name}" in text for name in PLUGIN_IDS
        ), "not all three plugins registered"
        # No actual POST management requests were dispatched (including local
        # synthetic routes); no model generation endpoint is contacted.
        assert not any(
            "POST" in line and (
                "/management/api-call" in line or "/management/requests/api-call" in line
                or "/v1/responses" in line or "/v1/chat/completions" in line
            )
            for line in text.splitlines()
        )
        if mode == "v8":
            assert not list(root.glob("scheduler-state.json*"))
        result["plugins_registered"] = 3
        print(json.dumps(result, ensure_ascii=False), flush=True)
        return result


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--host", action="append", required=True, help="version=absolute-host-binary")
    ap.add_argument("--scheduler", type=Path, required=True)
    ap.add_argument("--identity", type=Path, required=True)
    ap.add_argument("--keeper", type=Path, required=True)
    args = ap.parse_args()
    hosts = dict(item.split("=", 1) for item in args.host)
    assert set(hosts) == {"8.1.41", "8.1.44", "8.2.0"}
    paths = {version: Path(path).resolve(strict=True) for version, path in hosts.items()}
    cases = [(version, host, "v8") for version, host in paths.items()]
    cases.extend((version, paths[version], "v0") for version in ("8.1.41", "8.1.44"))
    with concurrent.futures.ThreadPoolExecutor(max_workers=3) as pool:
        futures = [pool.submit(run_case, v, h, mode, args) for v, h, mode in cases]
        for f in futures:
            f.result()
    print("Five isolated actual-host compatibility cases passed.", flush=True)


if __name__ == "__main__":
    main()
