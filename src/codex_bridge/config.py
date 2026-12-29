"""Configuration, path discovery, and platform helpers for codex-bridge."""
from __future__ import annotations

import os
import platform
import re
import shutil
import subprocess
from pathlib import Path
from typing import List, Optional


def get_codex_home() -> Path:
    return Path(os.environ.get("CODEX_HOME", "~/.codex")).expanduser()


def get_bridge_home() -> Path:
    path = Path(os.environ.get("CODEX_BRIDGE_HOME", "~/.codex-bridge")).expanduser()
    path.mkdir(parents=True, exist_ok=True)
    return path


def get_ledger_db_path() -> Path:
    return get_bridge_home() / "ledger.sqlite"


def get_events_jsonl_path() -> Path:
    return get_bridge_home() / "events.jsonl"


def get_state_db_path() -> Path:
    return get_codex_home() / "state_5.sqlite"


def get_goals_db_path() -> Path:
    return get_codex_home() / "goals_1.sqlite"


def get_queue_db_path() -> Path:
    return get_codex_home() / "queue_1.sqlite"


def get_daemon_socket_path() -> Path:
    return get_codex_home() / "app-server-control" / "app-server-control.sock"


def _resolve_windows_native_codex(cmd_path: str) -> Optional[str]:
    """Resolve an npm codex.CMD/.bat shim on Windows to its native codex.exe binary."""
    p = Path(cmd_path)
    if p.suffix.lower() not in (".cmd", ".bat", ".ps1"):
        return None
    npm_pkg = p.parent / "node_modules" / "@openai" / "codex"
    if npm_pkg.is_dir():
        for exe in npm_pkg.glob("node_modules/@openai/codex-win32-*/vendor/*/bin/codex.exe"):
            if exe.is_file():
                return str(exe)
        for exe in npm_pkg.glob("vendor/*/bin/codex.exe"):
            if exe.is_file():
                return str(exe)
    return None


def find_codex_bin() -> str:
    env_bin = os.environ.get("CODEX_BIN")
    if env_bin and os.path.isfile(env_bin) and os.access(env_bin, os.X_OK):
        return env_bin

    found = shutil.which("codex")
    if found:
        if platform.system() == "Windows":
            native = _resolve_windows_native_codex(found)
            if native:
                return native
        return found

    candidates = [
        Path("~/.local/bin/codex").expanduser(),
        Path("/opt/homebrew/bin/codex"),
        Path("/usr/local/bin/codex"),
        Path("/Applications/ChatGPT.app/Contents/Resources/codex-cli/CodexCLI.app/Contents/MacOS/codex"),
    ]
    if platform.system() == "Windows":
        local_app = os.environ.get("LOCALAPPDATA")
        if local_app:
            codex_bins = sorted(
                Path(local_app).glob("OpenAI/Codex/bin/*/codex.exe"),
                key=lambda p: p.stat().st_mtime,
                reverse=True,
            )
            candidates = list(codex_bins) + candidates
    for cand in candidates:
        if cand.is_file() and os.access(str(cand), os.X_OK):
            return str(cand)
    return "codex"


def thread_deep_link(thread_id: str) -> str:
    return f"codex://threads/{thread_id}"


def open_deep_link(url: str) -> bool:
    """Open a codex:// deep link on macOS, Windows, or Linux."""
    system = platform.system()
    try:
        if system == "Darwin":
            subprocess.Popen(
                ["open", url],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            )
            return True
        if system == "Windows" and hasattr(os, "startfile"):
            os.startfile(url)  # type: ignore[attr-defined]
            return True
        if system == "Linux" and shutil.which("xdg-open"):
            subprocess.Popen(
                ["xdg-open", url],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            )
            return True
    except Exception:
        return False
    return False


def fast_stdio_cmd(extra_config: Optional[List[str]] = None) -> List[str]:
    """Build a lightweight `codex app-server --stdio` command that skips heavy Desktop MCPs."""
    cmd = [find_codex_bin(), "-c", "mcp_servers.node_repl.enabled=false"]
    if extra_config:
        for item in extra_config:
            cmd.extend(["-c", item])
    cmd.extend(["app-server", "--stdio"])
    return cmd


def _find_git_root(path: Path) -> Optional[Path]:
    """Return the nearest ancestor directory containing `.git`, or None."""
    for candidate in (path, *path.parents):
        try:
            if (candidate / ".git").exists():
                return candidate
        except OSError:
            continue
    return None


def is_project_trusted(cwd: str, config_path: Optional[Path] = None) -> bool:
    """Return True if `cwd` (or its enclosing git root) has trust_level = 'trusted' in Codex config.toml."""
    cfg = config_path or (get_codex_home() / "config.toml")
    if not cfg.is_file():
        return False
    try:
        target = Path(os.path.normcase(os.path.abspath(os.path.expanduser(cwd))))
        text = cfg.read_text(encoding="utf-8", errors="replace")
    except Exception:
        return False

    current_project: Optional[Path] = None
    header_dq_re = re.compile(r'^\s*\[projects\."((?:[^"\\]|\\.)+)"\]\s*$')
    header_sq_re = re.compile(r"^\s*\[projects\.'([^']+)'\]\s*$")
    any_header_re = re.compile(r"^\s*\[.+\]\s*$")
    trust_re = re.compile(r'^\s*trust_level\s*=\s*"([^"]+)"')
    project_trust: dict[Path, str] = {}

    for line in text.splitlines():
        m = header_dq_re.match(line)
        if m:
            raw_path = m.group(1).replace('\\"', '"').replace("\\\\", "\\")
            current_project = Path(os.path.normcase(os.path.abspath(os.path.expanduser(raw_path))))
            continue
        m_sq = header_sq_re.match(line)
        if m_sq:
            current_project = Path(os.path.normcase(os.path.abspath(os.path.expanduser(m_sq.group(1)))))
            continue
        if any_header_re.match(line):
            current_project = None
            continue
        if current_project is not None:
            tm = trust_re.match(line)
            if tm:
                project_trust[current_project] = tm.group(1)

    if target in project_trust:
        return project_trust[target] == "trusted"

    git_root = _find_git_root(target)
    if git_root is not None:
        norm_git_root = Path(os.path.normcase(str(git_root)))
        if norm_git_root in project_trust:
            return project_trust[norm_git_root] == "trusted"

    return False
