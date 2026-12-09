#!/usr/bin/env python3
"""
QQ 群多账号实时监控与断线回溯补抓脚本（单文件、一键运行）

功能特性：
    1. 自动依赖安装：首次运行若缺少 websockets，自动调用 pip 安装。
    2. Lagrange.OneBot 全自动下载托管：
       - 自动识别操作系统与 CPU 架构，从 GitHub Releases（支持镜像加速或直链）下载并解压 Lagrange.OneBot；
       - 按每个 QQ 号自动隔离工作目录并生成对齐端口/Token 的 appsettings.json；
       - 首次运行在终端直接展示扫码登录二维码，扫码后自动保存凭证，后续启动全自动无感连接。
    3. 配置文件驱动：统一使用 JSON 配置文件（默认 qq_monitor_config.json），首次运行自动生成模板。
    4. 多 QQ 号并发监控：单进程 asyncio 并发监控多个 QQ 号，共用 SQLite（WAL）按 self_id 隔离存储。
    5. 群级黑白名单过滤：每个 QQ 号可独立配置 include_groups / exclude_groups，同时作用于实时监听与断线回溯。
    6. 断线回溯补抓：断线重连或重启上线后，按每个群的本地水位线自动分页补抓遗漏消息，严格幂等去重。

一键运行：
    python qq_group_monitor.py
    python qq_group_monitor.py --config path/to/config.json
"""

from __future__ import annotations

import argparse
import asyncio
import csv
import html
import importlib
import io
import json
import logging
import os
import platform
import random
import re
import shlex
import shutil
import signal
import socket
import sqlite3
import stat
import subprocess
import sys
import tarfile
import threading
import time
import urllib.request
import uuid
import zipfile
import zlib
from dataclasses import dataclass, field
from datetime import datetime
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any, Optional
from urllib.parse import parse_qs, quote, urlparse


# ============================================================================
# 1. 自动依赖检查与安装
# ============================================================================


def ensure_websockets() -> tuple[Any, Any]:
    """确保 websockets 已安装；若缺失则自动通过 pip 安装后导入。"""
    try:
        ws_mod = importlib.import_module("websockets")
        exc_mod = importlib.import_module("websockets.exceptions")
        return ws_mod, exc_mod.ConnectionClosed
    except ImportError:
        print("[初始化] 未检测到 websockets，正在自动安装...", flush=True)
        try:
            subprocess.check_call([sys.executable, "-m", "pip", "install", "websockets"])
        except subprocess.CalledProcessError as exc:
            print(
                f"[错误] 自动安装 websockets 失败（退出码 {exc.returncode}），"
                "请检查网络或手动执行: pip install websockets",
                file=sys.stderr,
            )
            sys.exit(1)
        importlib.invalidate_caches()
        ws_mod = importlib.import_module("websockets")
        exc_mod = importlib.import_module("websockets.exceptions")
        print("[初始化] websockets 安装完成。", flush=True)
        return ws_mod, exc_mod.ConnectionClosed


websockets, ConnectionClosed = ensure_websockets()


# ============================================================================
# 2. 配置文件结构与默认模板
# ============================================================================

DEFAULT_CONFIG_PATH = Path("qq_monitor_config.json")
LAGRANGE_RELEASES_API = "https://api.github.com/repos/LagrangeDev/Lagrange.Core/releases?per_page=10"
NAPCAT_RELEASES_APIS = (
    "https://api.github.com/repos/XingYunStar/NapCatQQ/releases?per_page=5",
    "https://api.github.com/repos/NapNeko/NapCatQQ/releases?per_page=5",
)

DEFAULT_CONFIG_TEMPLATE: dict[str, Any] = {
    "db_path": "qq_group_messages.db",
    "log_level": "INFO",
    "api_timeout": 15.0,
    "heartbeat_timeout": 90.0,
    "reconnect_min_delay": 2.0,
    "reconnect_max_delay": 60.0,
    "backfill_page_size": 50,
    "backfill_max_pages": 20,
    "backfill_concurrency": 3,
    "cold_start_pull_count": 20,
    "napcat": {
        "runtime_dir": "runtime/napcat",
        "github_mirror": "",
        "download_url": "",
    },
    "lagrange": {
        "runtime_dir": "runtime/lagrange",
        "github_mirror": "",
        "download_url": "",
        "sign_server_url": "",
    },
    "web": {
        "enabled": True,
        "host": "127.0.0.1",
        "port": 8080,
    },
    "llm": {
        "enabled": False,
        "base_url": "https://api.deepseek.com/v1",
        "api_key": "",
        "model": "deepseek-chat",
        "categories": ["重要进展", "bug反馈", "负面情绪", "无价值信息"],
        "system_prompt": "",
        "batch_size": 1,
        "poll_interval": 3.0,
        "timeout": 30.0,
        "classify_backfilled": False,
    },
    "zhihu": {
        "enabled": False,
        "profile_dir": "runtime/zhihu_profile",
        "headless": False,
        "follow_enabled": True,
        "keywords": ["哥德巴赫猜想", "歌德巴赫猜想"],
        "question_urls": [],
        "poll_interval_min": 600,
        "poll_interval_max": 1200,
    },
    "github": {
        "enabled": True,
        "repos": ["CGandGameEngineLearner/goldbach-proofs"],
        "token": "",
        "use_gh_cli": True,
        "include_issues": True,
        "include_discussions": True,
        "poll_interval": 180.0,
        "per_page": 30,
    },
    "accounts": [
        {
            "qq": 0,
            "password": "",
            "enabled": True,
            "ws_url": "ws://127.0.0.1:3001",
            "access_token": "",
            "include_groups": [],
            "exclude_groups": [],
            "protocol": {
                "mode": "napcat",
                "command": "",
                "cwd": "",
                "startup_timeout": 180.0,
            },
        },
        {
            "qq": 0,
            "password": "",
            "enabled": False,
            "ws_url": "ws://127.0.0.1:3002",
            "access_token": "",
            "include_groups": [],
            "exclude_groups": [],
            "protocol": {
                "mode": "napcat",
                "command": "",
                "cwd": "",
                "startup_timeout": 180.0,
            },
        },
    ],
}


@dataclass(frozen=True)
class NapCatConfig:
    runtime_dir: Path = Path("runtime/napcat")
    github_mirror: str = ""
    download_url: str = ""


@dataclass(frozen=True)
class LagrangeConfig:
    runtime_dir: Path = Path("runtime/lagrange")
    github_mirror: str = ""
    download_url: str = ""
    sign_server_url: str = ""


@dataclass(frozen=True)
class WebConfig:
    enabled: bool = True
    host: str = "127.0.0.1"
    port: int = 8080


@dataclass(frozen=True)
class LLMConfig:
    enabled: bool = False
    base_url: str = "https://api.deepseek.com/v1"
    api_key: str = field(default="", repr=False)
    model: str = "deepseek-chat"
    categories: tuple[str, ...] = ("重要进展", "bug反馈", "负面情绪", "无价值信息")
    system_prompt: str = ""
    batch_size: int = 1
    poll_interval: float = 3.0
    timeout: float = 30.0
    classify_backfilled: bool = False


@dataclass(frozen=True)
class ZhihuConfig:
    enabled: bool = False
    profile_dir: Path = Path("runtime/zhihu_profile")
    headless: bool = False
    follow_enabled: bool = True
    keywords: tuple[str, ...] = ("哥德巴赫猜想", "歌德巴赫猜想")
    question_urls: tuple[str, ...] = ()
    poll_interval_min: int = 600
    poll_interval_max: int = 1200


@dataclass(frozen=True)
class GitHubConfig:
    enabled: bool = True
    repos: tuple[str, ...] = ("CGandGameEngineLearner/goldbach-proofs",)
    token: str = field(default="", repr=False)
    use_gh_cli: bool = True
    include_issues: bool = True
    include_discussions: bool = True
    poll_interval: float = 180.0
    per_page: int = 30


@dataclass(frozen=True)
class ProtocolLaunchConfig:
    mode: str = "napcat"  # napcat | lagrange | custom | external
    command: str | list[str] = ""
    cwd: Optional[Path] = None
    startup_timeout: float = 180.0


@dataclass(frozen=True)
class AccountConfig:
    qq: int
    ws_url: str
    password: str = field(default="", repr=False)
    access_token: str = ""
    enabled: bool = True
    include_groups: frozenset[int] = field(default_factory=frozenset)
    exclude_groups: frozenset[int] = field(default_factory=frozenset)
    protocol: ProtocolLaunchConfig = field(default_factory=ProtocolLaunchConfig)

    def should_monitor_group(self, group_id: int) -> bool:
        """
        群过滤规则：
        1. 若在 exclude_groups 中，始终忽略；
        2. 若 include_groups 非空，则仅监控 include_groups 中的群；
        3. 若 include_groups 为空，则监控除 exclude_groups 外的所有群。
        """
        if group_id in self.exclude_groups:
            return False
        if self.include_groups and group_id not in self.include_groups:
            return False
        return True


@dataclass(frozen=True)
class AppConfig:
    db_path: Path
    log_level: str
    api_timeout: float
    heartbeat_timeout: float
    reconnect_min_delay: float
    reconnect_max_delay: float
    backfill_page_size: int
    backfill_max_pages: int
    backfill_concurrency: int
    cold_start_pull_count: int
    napcat: NapCatConfig
    lagrange: LagrangeConfig
    web: WebConfig
    llm: LLMConfig
    zhihu: ZhihuConfig
    github: GitHubConfig
    accounts: tuple[AccountConfig, ...]


def write_default_config(path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        json.dumps(DEFAULT_CONFIG_TEMPLATE, ensure_ascii=False, indent=2) + "\n",
        encoding="utf-8",
    )


def load_config(path: Path, require_enabled_accounts: bool = True) -> AppConfig:
    raw = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(raw, dict):
        raise ValueError("配置文件根节点必须是 JSON 对象")

    napcat_raw = raw.get("napcat") or {}
    if not isinstance(napcat_raw, dict):
        raise ValueError("napcat 配置必须是对象")
    napcat_cfg = NapCatConfig(
        runtime_dir=Path(str(napcat_raw.get("runtime_dir") or "runtime/napcat")),
        github_mirror=str(napcat_raw.get("github_mirror") or "").strip(),
        download_url=str(napcat_raw.get("download_url") or "").strip(),
    )

    lagrange_raw = raw.get("lagrange") or {}
    if not isinstance(lagrange_raw, dict):
        raise ValueError("lagrange 配置必须是对象")
    lagrange_cfg = LagrangeConfig(
        runtime_dir=Path(str(lagrange_raw.get("runtime_dir") or "runtime/lagrange")),
        github_mirror=str(lagrange_raw.get("github_mirror") or "").strip(),
        download_url=str(lagrange_raw.get("download_url") or "").strip(),
        sign_server_url=str(lagrange_raw.get("sign_server_url") or "").strip(),
    )

    web_raw = raw.get("web") or {}
    if not isinstance(web_raw, dict):
        raise ValueError("web 配置必须是对象")
    web_cfg = WebConfig(
        enabled=bool(web_raw.get("enabled", True)),
        host=str(web_raw.get("host") or "127.0.0.1").strip(),
        port=int(web_raw.get("port", 8080)),
    )

    llm_raw = raw.get("llm") or {}
    if not isinstance(llm_raw, dict):
        raise ValueError("llm 配置必须是对象")
    raw_cats = llm_raw.get("categories") or list(LLMConfig.categories)
    categories = tuple(str(c).strip() for c in raw_cats if str(c).strip()) or LLMConfig.categories
    llm_cfg = LLMConfig(
        enabled=bool(llm_raw.get("enabled", False)),
        base_url=str(llm_raw.get("base_url") or "https://api.deepseek.com/v1").strip().rstrip("/"),
        api_key=str(llm_raw.get("api_key") or "").strip(),
        model=str(llm_raw.get("model") or "deepseek-chat").strip(),
        categories=categories,
        system_prompt=str(llm_raw.get("system_prompt") or "").strip(),
        batch_size=max(1, min(50, int(llm_raw.get("batch_size", 10)))),
        poll_interval=max(0.5, float(llm_raw.get("poll_interval", 3.0))),
        timeout=max(5.0, float(llm_raw.get("timeout", 30.0))),
        classify_backfilled=bool(llm_raw.get("classify_backfilled", False)),
    )

    zhihu_raw = raw.get("zhihu") or {}
    if not isinstance(zhihu_raw, dict):
        raise ValueError("zhihu 配置必须是对象")
    pmin = max(60, int(zhihu_raw.get("poll_interval_min", 600)))
    pmax = max(pmin, int(zhihu_raw.get("poll_interval_max", 1200)))
    zhihu_cfg = ZhihuConfig(
        enabled=bool(zhihu_raw.get("enabled", False)),
        profile_dir=Path(str(zhihu_raw.get("profile_dir") or "runtime/zhihu_profile")),
        headless=bool(zhihu_raw.get("headless", False)),
        follow_enabled=bool(zhihu_raw.get("follow_enabled", True)),
        keywords=tuple(str(k).strip() for k in (zhihu_raw.get("keywords") or []) if str(k).strip()),
        question_urls=tuple(str(u).strip() for u in (zhihu_raw.get("question_urls") or []) if str(u).strip()),
        poll_interval_min=pmin,
        poll_interval_max=pmax,
    )

    github_raw = raw.get("github") or {}
    if not isinstance(github_raw, dict):
        raise ValueError("github 配置必须是对象")
    raw_repos = github_raw.get("repos")
    if raw_repos is None:
        repos = ("CGandGameEngineLearner/goldbach-proofs",)
    else:
        repos = tuple(str(r).strip() for r in raw_repos if str(r).strip() and "/" in str(r))
    github_cfg = GitHubConfig(
        enabled=bool(github_raw.get("enabled", True)),
        repos=repos,
        token=str(github_raw.get("token") or "").strip(),
        use_gh_cli=bool(github_raw.get("use_gh_cli", True)),
        include_issues=bool(github_raw.get("include_issues", True)),
        include_discussions=bool(github_raw.get("include_discussions", True)),
        poll_interval=max(30.0, float(github_raw.get("poll_interval", 180.0))),
        per_page=max(5, min(100, int(github_raw.get("per_page", 30)))),
    )

    raw_accounts = raw.get("accounts")
    if not isinstance(raw_accounts, list) or not raw_accounts:
        raise ValueError("配置文件中 accounts 必须是非空数组")

    accounts: list[AccountConfig] = []
    seen_qqs: set[int] = set()
    for idx, item in enumerate(raw_accounts):
        if not isinstance(item, dict):
            raise ValueError(f"accounts[{idx}] 必须是对象")
        enabled = bool(item.get("enabled", True))
        if not enabled:
            continue
        qq_raw = str(item.get("qq") or "").strip()
        qq = int(qq_raw) if qq_raw.isdigit() else 0
        if qq <= 0:
            if require_enabled_accounts:
                raise ValueError(f"请在配置文件 accounts[{idx}].qq 中填写有效的 QQ 号（正整数）")
            continue
        if qq in seen_qqs:
            raise ValueError(f"配置文件中存在重复的 QQ 号: {qq}")
        seen_qqs.add(qq)

        ws_url = str(item.get("ws_url") or "").strip()
        if not ws_url.startswith(("ws://", "wss://")):
            raise ValueError(f"accounts[{idx}].ws_url 必须以 ws:// 或 wss:// 开头")

        include_groups = frozenset(int(g) for g in (item.get("include_groups") or []))
        exclude_groups = frozenset(int(g) for g in (item.get("exclude_groups") or []))

        proto_raw = item.get("protocol") or {}
        if not isinstance(proto_raw, dict):
            raise ValueError(f"accounts[{idx}].protocol 必须是对象")
        mode = str(proto_raw.get("mode") or "napcat").strip().lower()
        if mode not in ("napcat", "lagrange", "custom", "external"):
            raise ValueError(f"accounts[{idx}].protocol.mode 必须是 napcat / lagrange / custom / external")
        cwd_raw = str(proto_raw.get("cwd") or "").strip()
        protocol = ProtocolLaunchConfig(
            mode=mode,
            command=proto_raw.get("command") or "",
            cwd=Path(cwd_raw) if cwd_raw else None,
            startup_timeout=float(proto_raw.get("startup_timeout", 180.0)),
        )

        accounts.append(
            AccountConfig(
                qq=qq,
                ws_url=ws_url,
                password=str(item.get("password") or ""),
                access_token=str(item.get("access_token") or ""),
                enabled=bool(item.get("enabled", True)),
                include_groups=include_groups,
                exclude_groups=exclude_groups,
                protocol=protocol,
            )
        )

    enabled_accounts = tuple(acc for acc in accounts if acc.enabled)
    if require_enabled_accounts and not enabled_accounts:
        raise ValueError("配置文件中没有任何 enabled=true 的 QQ 账号")

    return AppConfig(
        db_path=Path(str(raw.get("db_path") or "qq_group_messages.db")),
        log_level=str(raw.get("log_level") or "INFO").upper(),
        api_timeout=float(raw.get("api_timeout", 15.0)),
        heartbeat_timeout=float(raw.get("heartbeat_timeout", 90.0)),
        reconnect_min_delay=float(raw.get("reconnect_min_delay", 2.0)),
        reconnect_max_delay=float(raw.get("reconnect_max_delay", 60.0)),
        backfill_page_size=int(raw.get("backfill_page_size", 50)),
        backfill_max_pages=int(raw.get("backfill_max_pages", 20)),
        backfill_concurrency=max(1, int(raw.get("backfill_concurrency", 3))),
        cold_start_pull_count=max(1, int(raw.get("cold_start_pull_count", 20))),
        napcat=napcat_cfg,
        lagrange=lagrange_cfg,
        web=web_cfg,
        llm=llm_cfg,
        zhihu=zhihu_cfg,
        github=github_cfg,
        accounts=enabled_accounts,
    )


# ============================================================================
# 3. Lagrange.OneBot 自动下载、配置生成与进程托管
# ============================================================================


def _parse_ws_host_port(ws_url: str) -> tuple[str, int]:
    parsed = urlparse(ws_url)
    host = parsed.hostname or "127.0.0.1"
    if parsed.port is not None:
        port = parsed.port
    else:
        port = 443 if parsed.scheme == "wss" else 80
    return host, port


def _is_tcp_port_open(host: str, port: int, timeout: float = 1.0) -> bool:
    try:
        with socket.create_connection((host, port), timeout=timeout):
            return True
    except OSError:
        return False


def _detect_rid() -> str:
    """返回当前平台对应的 .NET RID（如 win-x64 / linux-x64 / osx-arm64）。"""
    sys_name = platform.system().lower()
    machine = platform.machine().lower()

    if sys_name.startswith("win"):
        os_part = "win"
    elif sys_name == "darwin":
        os_part = "osx"
    elif sys_name == "linux":
        os_part = "linux"
    else:
        raise RuntimeError(f"暂不支持自动下载 Lagrange.OneBot 的操作系统: {sys_name}")

    if machine in ("x86_64", "amd64", "x64"):
        arch_part = "x64"
    elif machine in ("aarch64", "arm64"):
        arch_part = "arm64"
    elif machine in ("i386", "i686", "x86"):
        arch_part = "x86"
    else:
        raise RuntimeError(f"暂不支持自动下载 Lagrange.OneBot 的 CPU 架构: {machine}")

    return f"{os_part}-{arch_part}"


def _apply_mirror(url: str, mirror: str) -> str:
    if not mirror:
        return url
    mirror = mirror.rstrip("/")
    if url.startswith(mirror):
        return url
    return f"{mirror}/{url}"


class LagrangeBootstrapper:
    """负责自动下载、解压 Lagrange.OneBot 并为每个账号生成独立 appsettings.json。"""

    def __init__(self, cfg: LagrangeConfig, logger: logging.Logger) -> None:
        self.cfg = cfg
        self.logger = logger
        self.bin_dir = cfg.runtime_dir / "bin"
        self.accounts_dir = cfg.runtime_dir / "accounts"
        self._download_lock = asyncio.Lock()

    def _find_binary(self) -> Optional[Path]:
        if not self.bin_dir.exists():
            return None
        target_name = "Lagrange.OneBot.exe" if os.name == "nt" else "Lagrange.OneBot"
        for path in self.bin_dir.rglob(target_name):
            if path.is_file():
                return path
        return None

    async def ensure_binary(self) -> Path:
        existing = self._find_binary()
        if existing is not None:
            return existing

        async with self._download_lock:
            existing = self._find_binary()
            if existing is not None:
                return existing
            return await asyncio.to_thread(self._download_and_extract_sync)

    def _download_and_extract_sync(self) -> Path:
        rid = _detect_rid()
        download_url = self.cfg.download_url
        if not download_url:
            download_url = self._resolve_release_asset_url(rid)
        final_url = _apply_mirror(download_url, self.cfg.github_mirror)

        self.bin_dir.mkdir(parents=True, exist_ok=True)
        suffix = ".zip" if final_url.lower().endswith(".zip") else ".tar.gz"
        archive_path = self.cfg.runtime_dir / f"lagrange-{rid}{suffix}"

        self.logger.info("正在下载 Lagrange.OneBot (%s): %s", rid, final_url)
        req = urllib.request.Request(
            final_url,
            headers={"User-Agent": "qq-group-monitor/1.0"},
        )
        try:
            with urllib.request.urlopen(req, timeout=120) as resp, archive_path.open("wb") as out:
                shutil.copyfileobj(resp, out)
        except Exception as exc:
            if archive_path.exists():
                archive_path.unlink(missing_ok=True)
            raise RuntimeError(
                f"下载 Lagrange.OneBot 失败: {exc}。"
                "如国内访问 GitHub 受限，请在配置文件 lagrange.github_mirror 中设置镜像前缀"
                "或直接填写 lagrange.download_url。"
            ) from exc

        self.logger.info("下载完成，正在解压到 %s ...", self.bin_dir)
        try:
            if suffix == ".zip":
                with zipfile.ZipFile(archive_path, "r") as zf:
                    zf.extractall(self.bin_dir)
            else:
                with tarfile.open(archive_path, "r:*") as tf:
                    tf.extractall(self.bin_dir)
        finally:
            archive_path.unlink(missing_ok=True)

        binary = self._find_binary()
        if binary is None:
            raise RuntimeError(f"解压完成但未在 {self.bin_dir} 找到 Lagrange.OneBot 可执行文件")

        if os.name != "nt":
            binary.chmod(binary.stat().st_mode | stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH)
        self.logger.info("Lagrange.OneBot 已就绪: %s", binary)
        return binary

    def _resolve_release_asset_url(self, rid: str) -> str:
        self.logger.info("正在查询 Lagrange.OneBot 最新版本 (%s)...", rid)
        req = urllib.request.Request(
            LAGRANGE_RELEASES_API,
            headers={
                "User-Agent": "qq-group-monitor/1.0",
                "Accept": "application/vnd.github+json",
            },
        )
        with urllib.request.urlopen(req, timeout=30) as resp:
            releases = json.loads(resp.read().decode("utf-8"))

        if not isinstance(releases, list):
            raise RuntimeError("GitHub Releases API 返回格式异常")

        # 优先匹配 SelfContained 包，其次匹配任意包含 Lagrange.OneBot 与当前 RID 的包
        fallback_url: Optional[str] = None
        for rel in releases:
            for asset in rel.get("assets") or []:
                name = str(asset.get("name") or "")
                url = str(asset.get("browser_download_url") or "")
                lower = name.lower()
                if "lagrange.onebot" not in lower or rid not in lower:
                    continue
                if "selfcontained" in lower:
                    return url
                if fallback_url is None:
                    fallback_url = url

        if fallback_url:
            return fallback_url
        raise RuntimeError(f"未在 Lagrange.Core Releases 中找到适配 {rid} 的 Lagrange.OneBot 构建包")

    def prepare_account_dir(self, account: AccountConfig) -> Path:
        """为指定 QQ 号准备独立工作目录并同步 appsettings.json。"""
        acc_dir = self.accounts_dir / str(account.qq)
        acc_dir.mkdir(parents=True, exist_ok=True)
        settings_path = acc_dir / "appsettings.json"
        host, port = _parse_ws_host_port(account.ws_url)

        existing: dict[str, Any] = {}
        if settings_path.exists():
            try:
                existing = json.loads(settings_path.read_text(encoding="utf-8"))
            except json.JSONDecodeError:
                existing = {}

        settings: dict[str, Any] = {
            "Logging": existing.get("Logging")
            or {"LogLevel": {"Default": "Information", "Microsoft": "Warning"}},
            "SignServerUrl": self.cfg.sign_server_url or existing.get("SignServerUrl", ""),
            "Account": {
                **(existing.get("Account") or {}),
                "Uin": account.qq,
                "Protocol": (existing.get("Account") or {}).get("Protocol", "Linux"),
                "AutoReconnect": True,
                "GetOptimumServer": True,
            },
            "Message": {
                **(existing.get("Message") or {}),
                "IgnoreSelf": True,
                "StringPost": False,
            },
            "QrCode": {
                **(existing.get("QrCode") or {}),
                "ConsoleCompatibilityMode": False,
            },
            "Implementations": [
                {
                    "Type": "ForwardWebSocket",
                    "Host": host,
                    "Port": port,
                    "HeartBeatInterval": 5000,
                    "AccessToken": account.access_token,
                }
            ],
        }
        settings_path.write_text(
            json.dumps(settings, ensure_ascii=False, indent=2) + "\n",
            encoding="utf-8",
        )
        return acc_dir


class NapCatBootstrapper:
    """自动下载并托管 NapCatQQ（免签名服务器，适合长期稳定挂机）。"""

    def __init__(self, cfg: NapCatConfig, logger: logging.Logger) -> None:
        self.cfg = cfg
        self.logger = logger
        self.accounts_dir = cfg.runtime_dir / "accounts"
        self._download_lock = asyncio.Lock()

    def _find_ready_launcher(self, acc_dir: Path, qq: int) -> Optional[tuple[list[str], Path]]:
        """查找 NapCat 离线完整包启动入口（优先直跑 node.exe index.js，不弹 PowerShell）。"""
        if not acc_dir.exists():
            return None
        if os.name == "nt":
            # 1. NapCat.Shell.Windows.Node.zip：根目录直接自带 node.exe + index.js
            node_exe = acc_dir / "node.exe"
            index_js = acc_dir / "index.js"
            if node_exe.is_file() and index_js.is_file():
                return ([str(node_exe.resolve()), str(index_js.resolve()), "-q", str(qq)], acc_dir)
            # 2. 若已有同级 QQ.exe + NapCatWinBootMain.exe，直接启动
            for boot_exe in acc_dir.rglob("NapCatWinBootMain.exe"):
                if boot_exe.is_file() and (boot_exe.parent / "QQ.exe").is_file():
                    return ([str(boot_exe.resolve()), str(qq)], boot_exe.parent)
        else:
            for name in ("launcher.sh", "napcat.sh"):
                for p in acc_dir.rglob(name):
                    if p.is_file():
                        p.chmod(p.stat().st_mode | stat.S_IXUSR)
                        return (["bash", str(p.resolve()), str(qq)], p.parent)
        return None

    async def prepare_account(self, account: AccountConfig) -> tuple[list[str], Path]:
        acc_dir = self.accounts_dir / str(account.qq)
        launcher = self._find_ready_launcher(acc_dir, account.qq)
        if launcher is None:
            async with self._download_lock:
                launcher = self._find_ready_launcher(acc_dir, account.qq)
                if launcher is None:
                    await asyncio.to_thread(self._ensure_package_extracted_sync, acc_dir)
                    launcher = self._find_ready_launcher(acc_dir, account.qq)

        if launcher is None:
            raise RuntimeError(f"未在 {acc_dir} 找到 NapCatQQ 启动脚本（launcher.bat / NapCatWinBootMain.exe）")

        self._write_onebot_config(acc_dir, account)
        return launcher

    def _ensure_package_extracted_sync(self, acc_dir: Path) -> None:
        self.cfg.runtime_dir.mkdir(parents=True, exist_ok=True)
        archive_path = self.cfg.runtime_dir / "NapCat-Windows-Node.zip"

        if not archive_path.exists():
            download_url = self.cfg.download_url or self._resolve_release_asset_url()
            final_url = _apply_mirror(download_url, self.cfg.github_mirror)
            self.logger.info("正在下载 NapCatQQ 完整离线包（约 120MB，免签名服）: %s", final_url)
            req = urllib.request.Request(
                final_url,
                headers={"User-Agent": "qq-group-monitor/1.0"},
            )
            tmp_path = archive_path.with_suffix(".zip.tmp")
            try:
                with urllib.request.urlopen(req, timeout=300) as resp, tmp_path.open("wb") as out:
                    shutil.copyfileobj(resp, out)
                tmp_path.replace(archive_path)
            except Exception as exc:
                tmp_path.unlink(missing_ok=True)
                raise RuntimeError(
                    f"下载 NapCatQQ 失败: {exc}。"
                    "如国内访问 GitHub 受限，请在配置文件 napcat.github_mirror 中填写镜像前缀"
                    "或直接填写 napcat.download_url。"
                ) from exc

        acc_dir.mkdir(parents=True, exist_ok=True)
        self.logger.info("正在解压 NapCatQQ 到 %s ...", acc_dir)
        with zipfile.ZipFile(archive_path, "r") as zf:
            zf.extractall(acc_dir)

    def _resolve_release_asset_url(self) -> str:
        self.logger.info("正在查询 NapCatQQ 最新完整离线包版本...")
        prefer_keywords = (
            ("napcat.shell.windows.node.zip", "napcat.shell.zip")
            if os.name == "nt"
            else ("napcat.shell.zip",)
        )
        last_err: Optional[Exception] = None
        for api_url in NAPCAT_RELEASES_APIS:
            try:
                req = urllib.request.Request(
                    api_url,
                    headers={
                        "User-Agent": "qq-group-monitor/1.0",
                        "Accept": "application/vnd.github+json",
                    },
                )
                with urllib.request.urlopen(req, timeout=30) as resp:
                    releases = json.loads(resp.read().decode("utf-8"))
                if not isinstance(releases, list):
                    continue
                for kw in prefer_keywords:
                    for rel in releases:
                        for asset in rel.get("assets") or []:
                            name = str(asset.get("name") or "").lower()
                            url = str(asset.get("browser_download_url") or "")
                            if kw in name and url:
                                return url
            except Exception as exc:
                last_err = exc
                continue
        raise RuntimeError(f"未能自动获取 NapCatQQ 下载地址（最后错误: {last_err}）")

    def _write_onebot_config(self, acc_dir: Path, account: AccountConfig) -> None:
        host, port = _parse_ws_host_port(account.ws_url)
        onebot_cfg = {
            "network": {
                "httpServers": [],
                "httpSseServers": [],
                "httpClients": [],
                "websocketServers": [
                    {
                        "enable": True,
                        "name": "qq-monitor",
                        "host": host,
                        "port": port,
                        "reportSelfMessage": False,
                        "enableForcePushEvent": True,
                        "messagePostFormat": "array",
                        "token": account.access_token,
                        "debug": False,
                        "heartInterval": 30000,
                    }
                ],
                "websocketClients": [],
                "plugins": [],
            },
            "musicSignUrl": "",
            "enableLocalFile2Url": False,
            "parseMultMsg": False,
        }
        payload = json.dumps(onebot_cfg, ensure_ascii=False, indent=2) + "\n"

        # 写入所有已存在的 napcat/config 或 config 目录，若尚未生成则预创建 napcat/config
        config_dirs = [
            p for p in acc_dir.rglob("config")
            if p.is_dir() and ("napcat" in p.parent.name.lower() or p.parent == acc_dir)
        ]
        if not config_dirs:
            default_cfg_dir = acc_dir / "napcat" / "config"
            default_cfg_dir.mkdir(parents=True, exist_ok=True)
            config_dirs = [default_cfg_dir]

        for cfg_dir in config_dirs:
            (cfg_dir / f"onebot11_{account.qq}.json").write_text(payload, encoding="utf-8")
            (cfg_dir / "onebot11.json").write_text(payload, encoding="utf-8")


class ProtocolProcessManager:
    """按账号配置自动启动并托管协议端进程（NapCatQQ / Lagrange.OneBot / 自定义命令）。"""

    def __init__(
        self,
        napcat_cfg: NapCatConfig,
        lagrange_cfg: LagrangeConfig,
        logger: logging.Logger,
    ) -> None:
        self._logger = logger
        self._napcat = NapCatBootstrapper(napcat_cfg, logger)
        self._lagrange = LagrangeBootstrapper(lagrange_cfg, logger)
        self._processes: dict[int, subprocess.Popen[Any]] = {}

    async def ensure_started(self, account: AccountConfig) -> None:
        proto = account.protocol
        if proto.mode == "external":
            return

        host, port = _parse_ws_host_port(account.ws_url)
        if _is_tcp_port_open(host, port):
            self._logger.debug("[%d] 协议端端口 %s:%d 已在监听，直接连接", account.qq, host, port)
            return

        existing = self._processes.get(account.qq)
        if existing is None or existing.poll() is not None:
            if proto.mode == "napcat":
                cmd, cwd = await self._napcat.prepare_account(account)
                self._logger.info(
                    "[%d] 正在启动托管 NapCatQQ（免签名服，首次登录请扫码）: %s",
                    account.qq,
                    cmd,
                )
            elif proto.mode == "lagrange":
                binary = await self._lagrange.ensure_binary()
                acc_dir = self._lagrange.prepare_account_dir(account)
                cmd = [str(binary.resolve())]
                cwd = acc_dir
                self._logger.info(
                    "[%d] 正在启动托管 Lagrange.OneBot（首次登录请扫描终端二维码或查看 %s）",
                    account.qq,
                    acc_dir / "qr-0.png",
                )
            else:
                if not proto.command:
                    raise RuntimeError(f"[{account.qq}] protocol.mode=custom 但未配置 command")
                cmd = (
                    shlex.split(proto.command, posix=(os.name != "nt"))
                    if isinstance(proto.command, str)
                    else list(proto.command)
                )
                cwd = proto.cwd
                self._logger.info("[%d] 正在启动自定义协议端: %s", account.qq, cmd)

            env = os.environ.copy()
            if account.password:
                env["ACCOUNT"] = str(account.qq)
                env["NAPCAT_QUICK_PASSWORD"] = account.password

            proc = subprocess.Popen(cmd, cwd=str(cwd) if cwd else None, env=env)
            self._processes[account.qq] = proc

        deadline = time.monotonic() + proto.startup_timeout
        while time.monotonic() < deadline:
            if _is_tcp_port_open(host, port, timeout=0.5):
                self._logger.info("[%d] 协议端已就绪 (%s:%d)", account.qq, host, port)
                return
            proc = self._processes.get(account.qq)
            if proc is not None and proc.poll() is not None:
                raise RuntimeError(f"协议端进程提前退出（exit code={proc.returncode}）")
            await asyncio.sleep(0.5)

        self._logger.warning(
            "[%d] 等待协议端端口 %s:%d 就绪超时（%.0fs），将继续尝试连接",
            account.qq,
            host,
            port,
            proto.startup_timeout,
        )

    def terminate_all(self) -> None:
        for qq, proc in list(self._processes.items()):
            if proc.poll() is not None:
                continue
            self._logger.info("[%d] 正在停止托管的协议端进程 (pid=%d)...", qq, proc.pid)
            try:
                proc.terminate()
                proc.wait(timeout=5.0)
            except Exception:
                try:
                    proc.kill()
                except Exception:
                    pass
        self._processes.clear()


# ============================================================================
# 4. SQLite 持久化与幂等去重层
# ============================================================================


@dataclass(frozen=True)
class GroupWatermark:
    group_id: int
    last_message_id: Optional[int]
    last_message_seq: Optional[int]
    last_message_time: int


@dataclass(frozen=True)
class NormalizedMessage:
    self_id: int
    group_id: int
    message_id: int
    message_seq: Optional[int]
    user_id: int
    sender_name: str
    raw_message: str
    message_json: str
    timestamp: int
    is_backfilled: bool = False


class MessageStore:
    """基于 SQLite (WAL) 的多账号群消息与同步水位线存储。"""

    def __init__(self, db_path: Path) -> None:
        self.db_path = db_path
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._conn = sqlite3.connect(str(self.db_path), timeout=30.0)
        self._conn.row_factory = sqlite3.Row
        self._init_schema()

    def _init_schema(self) -> None:
        with self._conn:
            self._conn.execute("PRAGMA journal_mode=WAL;")
            self._conn.execute("PRAGMA synchronous=NORMAL;")
            self._conn.execute("PRAGMA foreign_keys=ON;")
            self._conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS groups (
                    self_id           INTEGER NOT NULL,
                    group_id          INTEGER NOT NULL,
                    group_name        TEXT    NOT NULL DEFAULT '',
                    member_count      INTEGER NOT NULL DEFAULT 0,
                    last_message_id   INTEGER,
                    last_message_seq  INTEGER,
                    last_message_time INTEGER NOT NULL DEFAULT 0,
                    updated_at        INTEGER NOT NULL,
                    PRIMARY KEY (self_id, group_id)
                );

                CREATE TABLE IF NOT EXISTS messages (
                    id            INTEGER PRIMARY KEY AUTOINCREMENT,
                    self_id       INTEGER NOT NULL,
                    group_id      INTEGER NOT NULL,
                    message_id    INTEGER NOT NULL,
                    message_seq   INTEGER,
                    user_id       INTEGER NOT NULL,
                    sender_name   TEXT    NOT NULL DEFAULT '',
                    raw_message   TEXT    NOT NULL DEFAULT '',
                    message_json  TEXT    NOT NULL DEFAULT '[]',
                    timestamp     INTEGER NOT NULL,
                    is_backfilled INTEGER NOT NULL DEFAULT 0,
                    created_at    INTEGER NOT NULL,
                    UNIQUE (self_id, group_id, message_id)
                );

                CREATE INDEX IF NOT EXISTS idx_messages_group_time
                    ON messages (self_id, group_id, timestamp DESC);

                CREATE INDEX IF NOT EXISTS idx_messages_group_seq
                    ON messages (self_id, group_id, message_seq DESC);

                CREATE TABLE IF NOT EXISTS sync_state (
                    self_id         INTEGER PRIMARY KEY,
                    last_online_at  INTEGER NOT NULL,
                    last_offline_at INTEGER NOT NULL DEFAULT 0
                );
                """
            )
            # 平滑迁移：为已有数据库补充 LLM 分类列
            existing_cols = {
                row["name"]
                for row in self._conn.execute("PRAGMA table_info(messages)").fetchall()
            }
            migrations = (
                ("category", "TEXT NOT NULL DEFAULT ''"),
                ("category_reason", "TEXT NOT NULL DEFAULT ''"),
                ("category_confidence", "REAL NOT NULL DEFAULT 0"),
                ("classified_at", "INTEGER NOT NULL DEFAULT 0"),
            )
            for col_name, col_def in migrations:
                if col_name not in existing_cols:
                    self._conn.execute(f"ALTER TABLE messages ADD COLUMN {col_name} {col_def};")
            self._conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_messages_category ON messages (category, timestamp DESC);"
            )

    def upsert_groups(self, self_id: int, groups: list[dict[str, Any]]) -> None:
        now = int(time.time())
        rows = [
            (
                self_id,
                int(g["group_id"]),
                str(g.get("group_name") or ""),
                int(g.get("member_count") or 0),
                now,
            )
            for g in groups
            if g.get("group_id") is not None
        ]
        if not rows:
            return
        with self._conn:
            self._conn.executemany(
                """
                INSERT INTO groups (self_id, group_id, group_name, member_count, updated_at)
                VALUES (?, ?, ?, ?, ?)
                ON CONFLICT(self_id, group_id) DO UPDATE SET
                    group_name   = excluded.group_name,
                    member_count = excluded.member_count,
                    updated_at   = excluded.updated_at
                """,
                rows,
            )

    def get_watermark(self, self_id: int, group_id: int) -> GroupWatermark:
        row = self._conn.execute(
            """
            SELECT last_message_id, last_message_seq, last_message_time
            FROM groups
            WHERE self_id = ? AND group_id = ?
            """,
            (self_id, group_id),
        ).fetchone()
        if row is None:
            return GroupWatermark(group_id, None, None, 0)
        return GroupWatermark(
            group_id=group_id,
            last_message_id=row["last_message_id"],
            last_message_seq=row["last_message_seq"],
            last_message_time=int(row["last_message_time"] or 0),
        )

    def has_message(self, self_id: int, group_id: int, message_id: int) -> bool:
        row = self._conn.execute(
            """
            SELECT 1 FROM messages
            WHERE self_id = ? AND group_id = ? AND message_id = ?
            LIMIT 1
            """,
            (self_id, group_id, message_id),
        ).fetchone()
        return row is not None

    def save_messages(self, messages: list[NormalizedMessage]) -> int:
        if not messages:
            return 0
        now = int(time.time())
        inserted = 0
        latest_by_group: dict[tuple[int, int], NormalizedMessage] = {}

        with self._conn:
            for msg in messages:
                cursor = self._conn.execute(
                    """
                    INSERT OR IGNORE INTO messages (
                        self_id, group_id, message_id, message_seq,
                        user_id, sender_name, raw_message, message_json,
                        timestamp, is_backfilled, created_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        msg.self_id,
                        msg.group_id,
                        msg.message_id,
                        msg.message_seq,
                        msg.user_id,
                        msg.sender_name,
                        msg.raw_message,
                        msg.message_json,
                        msg.timestamp,
                        1 if msg.is_backfilled else 0,
                        now,
                    ),
                )
                if cursor.rowcount > 0:
                    inserted += 1

                key = (msg.self_id, msg.group_id)
                prev = latest_by_group.get(key)
                if prev is None or self._is_newer(msg, prev):
                    latest_by_group[key] = msg

            for (self_id, group_id), newest in latest_by_group.items():
                self._advance_watermark(self_id, group_id, newest, now)

        return inserted

    @staticmethod
    def _is_newer(candidate: NormalizedMessage, current: NormalizedMessage) -> bool:
        if candidate.message_seq is not None and current.message_seq is not None:
            return candidate.message_seq > current.message_seq
        if candidate.timestamp != current.timestamp:
            return candidate.timestamp > current.timestamp
        return candidate.message_id > current.message_id

    def _advance_watermark(
        self, self_id: int, group_id: int, msg: NormalizedMessage, now: int
    ) -> None:
        wm = self.get_watermark(self_id, group_id)
        should_update = False
        if wm.last_message_id is None:
            should_update = True
        elif msg.message_seq is not None and wm.last_message_seq is not None:
            should_update = msg.message_seq > wm.last_message_seq
        elif msg.timestamp > wm.last_message_time:
            should_update = True
        elif msg.timestamp == wm.last_message_time and msg.message_id > wm.last_message_id:
            should_update = True

        if not should_update:
            return

        self._conn.execute(
            """
            INSERT INTO groups (
                self_id, group_id, last_message_id, last_message_seq, last_message_time, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?)
            ON CONFLICT(self_id, group_id) DO UPDATE SET
                last_message_id   = excluded.last_message_id,
                last_message_seq  = COALESCE(excluded.last_message_seq, groups.last_message_seq),
                last_message_time = excluded.last_message_time,
                updated_at        = excluded.updated_at
            """,
            (
                self_id,
                group_id,
                msg.message_id,
                msg.message_seq,
                msg.timestamp,
                now,
            ),
        )

    def mark_online(self, self_id: int) -> None:
        now = int(time.time())
        with self._conn:
            self._conn.execute(
                """
                INSERT INTO sync_state (self_id, last_online_at, last_offline_at)
                VALUES (?, ?, 0)
                ON CONFLICT(self_id) DO UPDATE SET last_online_at = excluded.last_online_at
                """,
                (self_id, now),
            )

    def mark_offline(self, self_id: int) -> None:
        now = int(time.time())
        with self._conn:
            self._conn.execute(
                """
                INSERT INTO sync_state (self_id, last_online_at, last_offline_at)
                VALUES (?, ?, ?)
                ON CONFLICT(self_id) DO UPDATE SET last_offline_at = excluded.last_offline_at
                """,
                (self_id, now, now),
            )

    def fetch_unclassified_messages(
        self, limit: int, include_backfilled: bool
    ) -> list[dict[str, Any]]:
        backfill_clause = "" if include_backfilled else "AND m.is_backfilled = 0"
        rows = self._conn.execute(
            f"""
            SELECT m.id, m.self_id, m.group_id, COALESCE(g.group_name, '') AS group_name,
                   m.user_id, m.sender_name, m.raw_message, m.timestamp
            FROM messages m
            LEFT JOIN groups g ON m.self_id = g.self_id AND m.group_id = g.group_id
            WHERE m.classified_at = 0 {backfill_clause}
            ORDER BY m.id ASC
            LIMIT ?
            """,
            (limit,),
        ).fetchall()
        return [dict(r) for r in rows]

    def mark_messages_skipped(self, row_ids: list[int]) -> None:
        if not row_ids:
            return
        with self._conn:
            self._conn.executemany(
                "UPDATE messages SET classified_at = -1 WHERE id = ?",
                [(rid,) for rid in row_ids],
            )

    def save_classifications(
        self, items: list[tuple[int, str, str, float]]
    ) -> None:
        """批量保存分类结果: (row_id, category, reason, confidence)。"""
        if not items:
            return
        now = int(time.time())
        with self._conn:
            self._conn.executemany(
                """
                UPDATE messages
                SET category = ?, category_reason = ?, category_confidence = ?, classified_at = ?
                WHERE id = ?
                """,
                [(cat, reason, conf, now, rid) for rid, cat, reason, conf in items],
            )

    def close(self) -> None:
        self._conn.close()


# ============================================================================
# 5. 消息标准化工具
# ============================================================================


def extract_seq(payload: dict[str, Any]) -> Optional[int]:
    for key in ("message_seq", "real_seq", "seq"):
        val = payload.get(key)
        if val is not None:
            try:
                return int(val)
            except (TypeError, ValueError):
                continue
    return None


def _render_segments_preview(segments: list[Any]) -> str:
    parts: list[str] = []
    for seg in segments:
        if not isinstance(seg, dict):
            parts.append(str(seg))
            continue
        seg_type = seg.get("type", "")
        data = seg.get("data") or {}
        if seg_type == "text":
            parts.append(str(data.get("text", "")))
        elif seg_type == "at":
            parts.append(f"@{data.get('qq', '')}")
        elif seg_type == "image":
            parts.append("[图片]")
        elif seg_type == "face":
            parts.append(f"[表情:{data.get('id', '')}]")
        else:
            parts.append(f"[{seg_type}]")
    return "".join(parts)


def normalize_group_message(
    payload: dict[str, Any],
    default_self_id: int,
    default_group_id: Optional[int] = None,
    is_backfilled: bool = False,
) -> Optional[NormalizedMessage]:
    group_id_raw = payload.get("group_id", default_group_id)
    message_id_raw = payload.get("message_id")
    if group_id_raw is None or message_id_raw is None:
        return None

    sender = payload.get("sender") or {}
    sender_name = str(
        sender.get("card") or sender.get("nickname") or payload.get("user_id") or ""
    )
    message_field = payload.get("message", [])
    raw_message = str(payload.get("raw_message") or "")
    if not raw_message and isinstance(message_field, list):
        raw_message = _render_segments_preview(message_field)

    return NormalizedMessage(
        self_id=int(payload.get("self_id") or default_self_id),
        group_id=int(group_id_raw),
        message_id=int(message_id_raw),
        message_seq=extract_seq(payload),
        user_id=int(payload.get("user_id") or sender.get("user_id") or 0),
        sender_name=sender_name,
        raw_message=raw_message,
        message_json=json.dumps(message_field, ensure_ascii=False),
        timestamp=int(payload.get("time") or time.time()),
        is_backfilled=is_backfilled,
    )


# ============================================================================
# 6. 单账号 OneBot v11 WebSocket 监控与断线回溯引擎
# ============================================================================


class OneBotAPIError(RuntimeError):
    """OneBot API 调用返回失败或超时。"""


class AccountMonitor:
    def __init__(
        self,
        app_config: AppConfig,
        account: AccountConfig,
        store: MessageStore,
        proto_manager: ProtocolProcessManager,
        stop_event: asyncio.Event,
    ) -> None:
        self.app_config = app_config
        self.account = account
        self.store = store
        self.proto_manager = proto_manager
        self._stop_event = stop_event
        self.logger = logging.getLogger(f"qq.{account.qq}")
        self._ws: Any = None
        self._pending_calls: dict[str, asyncio.Future[dict[str, Any]]] = {}
        self._last_frame_at: float = 0.0
        self._backfill_task: Optional[asyncio.Task[None]] = None
        self._group_names: dict[int, str] = {}

    async def run_forever(self) -> None:
        delay = self.app_config.reconnect_min_delay
        while not self._stop_event.is_set():
            try:
                await self.proto_manager.ensure_started(self.account)
                await self._connect_and_serve()
                delay = self.app_config.reconnect_min_delay
            except asyncio.CancelledError:
                break
            except Exception as exc:
                self.logger.warning("连接中断或异常: %s", exc)
            finally:
                self._fail_all_pending("WebSocket 连接已断开")
                self.store.mark_offline(self.account.qq)
                if self._backfill_task and not self._backfill_task.done():
                    self._backfill_task.cancel()

            if self._stop_event.is_set():
                break

            jitter = random.uniform(0.0, 1.5)
            sleep_for = min(delay + jitter, self.app_config.reconnect_max_delay)
            self.logger.info("%.1f 秒后尝试重连...", sleep_for)
            try:
                await asyncio.wait_for(self._stop_event.wait(), timeout=sleep_for)
            except asyncio.TimeoutError:
                pass
            delay = min(delay * 2, self.app_config.reconnect_max_delay)

    async def _connect_and_serve(self) -> None:
        headers: dict[str, str] = {}
        if self.account.access_token:
            headers["Authorization"] = f"Bearer {self.account.access_token}"

        self.logger.info("正在连接 OneBot WebSocket: %s", self.account.ws_url)
        async with websockets.connect(
            self.account.ws_url,
            additional_headers=headers or None,
            ping_interval=20,
            ping_timeout=20,
            max_size=16 * 1024 * 1024,
        ) as ws:
            self._ws = ws
            self._last_frame_at = time.monotonic()
            self.logger.info("WebSocket 已连接，开始校验账号并同步群...")

            reader_task = asyncio.create_task(self._read_loop(ws), name=f"ws-reader-{self.account.qq}")
            watchdog_task = asyncio.create_task(self._watchdog_loop(ws), name=f"ws-watchdog-{self.account.qq}")
            stop_task = asyncio.create_task(self._stop_event.wait(), name=f"stop-{self.account.qq}")

            try:
                await self._verify_login_account()
                self.store.mark_online(self.account.qq)

                self._backfill_task = asyncio.create_task(
                    self._sync_groups_and_backfill(), name=f"backfill-{self.account.qq}"
                )

                done, pending = await asyncio.wait(
                    {reader_task, watchdog_task, stop_task},
                    return_when=asyncio.FIRST_COMPLETED,
                )
                for task in pending:
                    task.cancel()
                for task in done:
                    if task is not stop_task:
                        task.result()
            finally:
                self._ws = None
                for task in (reader_task, watchdog_task, stop_task):
                    if not task.done():
                        task.cancel()

    async def _read_loop(self, ws: Any) -> None:
        try:
            async for raw in ws:
                self._last_frame_at = time.monotonic()
                if not isinstance(raw, str):
                    continue
                try:
                    data = json.loads(raw)
                except json.JSONDecodeError:
                    continue
                await self._dispatch_frame(data)
        except ConnectionClosed as exc:
            raise RuntimeError(f"服务端关闭连接 (code={exc.code}, reason={exc.reason})") from exc

    async def _watchdog_loop(self, ws: Any) -> None:
        while not self._stop_event.is_set():
            await asyncio.sleep(10.0)
            idle = time.monotonic() - self._last_frame_at
            if idle > self.app_config.heartbeat_timeout:
                self.logger.warning("已 %.0f 秒无下行数据/心跳，主动断开重连", idle)
                await ws.close()
                raise RuntimeError("心跳超时")

    async def _dispatch_frame(self, data: dict[str, Any]) -> None:
        echo = data.get("echo")
        if echo is not None and str(echo) in self._pending_calls:
            fut = self._pending_calls.pop(str(echo))
            if not fut.done():
                fut.set_result(data)
            return

        post_type = data.get("post_type")
        if post_type == "message" and data.get("message_type") == "group":
            await self._handle_group_message_event(data)
        elif post_type == "meta_event":
            self._handle_meta_event(data)

    def _handle_meta_event(self, data: dict[str, Any]) -> None:
        meta_type = data.get("meta_event_type")
        if meta_type == "heartbeat":
            self.store.mark_online(self.account.qq)
        elif meta_type == "lifecycle" and data.get("sub_type") == "connect":
            self.logger.info("协议端上报 lifecycle.connect")

    async def _handle_group_message_event(self, data: dict[str, Any]) -> None:
        self_id = int(data.get("self_id") or 0)
        if self_id and self_id != self.account.qq:
            return

        group_id_raw = data.get("group_id")
        if group_id_raw is None or not self.account.should_monitor_group(int(group_id_raw)):
            return

        msg = normalize_group_message(data, default_self_id=self.account.qq)
        if msg is None:
            return

        inserted = self.store.save_messages([msg])
        if inserted > 0:
            group_label = self._group_names.get(msg.group_id, str(msg.group_id))
            self.logger.info(
                "[实时] [%s(%d)] %s(%d): %s",
                group_label,
                msg.group_id,
                msg.sender_name,
                msg.user_id,
                msg.raw_message[:120].replace("\n", " "),
            )

    async def call_api(self, action: str, params: Optional[dict[str, Any]] = None) -> Any:
        if self._ws is None:
            raise OneBotAPIError("WebSocket 未连接")

        echo = uuid.uuid4().hex
        loop = asyncio.get_running_loop()
        fut: asyncio.Future[dict[str, Any]] = loop.create_future()
        self._pending_calls[echo] = fut

        payload = {"action": action, "params": params or {}, "echo": echo}
        try:
            await self._ws.send(json.dumps(payload, ensure_ascii=False))
            resp = await asyncio.wait_for(fut, timeout=self.app_config.api_timeout)
        except asyncio.TimeoutError as exc:
            self._pending_calls.pop(echo, None)
            raise OneBotAPIError(f"API {action} 调用超时") from exc
        except Exception:
            self._pending_calls.pop(echo, None)
            raise

        status = resp.get("status")
        retcode = resp.get("retcode", 0)
        if status != "ok" and retcode != 0:
            raise OneBotAPIError(
                f"API {action} 失败: status={status}, retcode={retcode}, "
                f"msg={resp.get('message') or resp.get('wording')}"
            )
        return resp.get("data")

    def _fail_all_pending(self, reason: str) -> None:
        for echo, fut in list(self._pending_calls.items()):
            if not fut.done():
                fut.set_exception(OneBotAPIError(reason))
            self._pending_calls.pop(echo, None)

    async def _verify_login_account(self) -> None:
        info = await self.call_api("get_login_info")
        if not isinstance(info, dict) or info.get("user_id") is None:
            raise RuntimeError(f"无法获取登录账号信息: {info}")
        logged_in_qq = int(info["user_id"])
        nickname = str(info.get("nickname") or "")
        if logged_in_qq != self.account.qq:
            raise RuntimeError(
                f"登录账号不匹配：当前协议端登录 {logged_in_qq}({nickname})，配置为 {self.account.qq}"
            )
        self.logger.info("账号校验通过: %d (%s)", logged_in_qq, nickname)

    async def _sync_groups_and_backfill(self) -> None:
        try:
            groups = await self.call_api("get_group_list")
            if not isinstance(groups, list):
                self.logger.warning("get_group_list 返回格式异常: %s", type(groups))
                return

            monitored_groups = [
                g
                for g in groups
                if g.get("group_id") is not None
                and self.account.should_monitor_group(int(g["group_id"]))
            ]
            self.store.upsert_groups(self.account.qq, monitored_groups)
            self._group_names = {
                int(g["group_id"]): str(g.get("group_name") or g["group_id"])
                for g in monitored_groups
            }
            self.logger.info(
                "共加入 %d 个群，按规则监控 %d 个群，开始检查并回溯掉线期间消息...",
                len(groups),
                len(self._group_names),
            )

            sem = asyncio.Semaphore(self.app_config.backfill_concurrency)
            tasks = [
                asyncio.create_task(self._backfill_group_guarded(sem, gid))
                for gid in self._group_names
            ]
            results = await asyncio.gather(*tasks, return_exceptions=True)

            total_backfilled = 0
            failed_groups = 0
            for res in results:
                if isinstance(res, Exception):
                    failed_groups += 1
                else:
                    total_backfilled += res

            self.logger.info(
                "本轮回溯完成：共补抓新消息 %d 条（失败/不支持回溯的群 %d 个）",
                total_backfilled,
                failed_groups,
            )
        except asyncio.CancelledError:
            self.logger.debug("回溯任务已取消")
        except Exception as exc:
            self.logger.error("群同步与回溯过程异常: %s", exc)

    async def _backfill_group_guarded(self, sem: asyncio.Semaphore, group_id: int) -> int:
        async with sem:
            return await self._backfill_group(group_id)

    async def _backfill_group(self, group_id: int) -> int:
        watermark = self.store.get_watermark(self.account.qq, group_id)
        is_cold_start = watermark.last_message_id is None
        max_pages = 1 if is_cold_start else self.app_config.backfill_max_pages
        page_size = (
            self.app_config.cold_start_pull_count
            if is_cold_start
            else self.app_config.backfill_page_size
        )

        cursor_seq: Optional[int] = None
        seen_cursors: set[int] = set()
        total_inserted = 0

        for page in range(max_pages):
            params: dict[str, Any] = {"group_id": group_id, "count": page_size}
            if cursor_seq is not None:
                params["message_seq"] = cursor_seq

            try:
                data = await self.call_api("get_group_msg_history", params)
            except OneBotAPIError as exc:
                self.logger.debug("群 %d 历史回溯失败(page=%d): %s", group_id, page, exc)
                raise

            raw_messages = data.get("messages") if isinstance(data, dict) else None
            if not isinstance(raw_messages, list) or not raw_messages:
                break

            normalized: list[NormalizedMessage] = []
            for item in raw_messages:
                if not isinstance(item, dict):
                    continue
                msg = normalize_group_message(
                    item,
                    default_self_id=self.account.qq,
                    default_group_id=group_id,
                    is_backfilled=not is_cold_start,
                )
                if msg is not None:
                    normalized.append(msg)

            if not normalized:
                break

            to_save: list[NormalizedMessage] = []
            reached_watermark = False
            for msg in normalized:
                if not is_cold_start and self._is_at_or_before_watermark(msg, watermark):
                    reached_watermark = True
                    continue
                to_save.append(msg)

            if to_save:
                total_inserted += self.store.save_messages(to_save)

            if is_cold_start or reached_watermark:
                break

            oldest = min(
                normalized,
                key=lambda m: (
                    m.message_seq if m.message_seq is not None else m.timestamp,
                    m.message_id,
                ),
            )
            next_cursor = oldest.message_seq
            if next_cursor is None or next_cursor in seen_cursors:
                break
            seen_cursors.add(next_cursor)
            cursor_seq = next_cursor
            await asyncio.sleep(0.2)

        if total_inserted > 0:
            group_label = self._group_names.get(group_id, str(group_id))
            tag = "基线" if is_cold_start else "补抓"
            self.logger.info("[%s] [%s(%d)] 新增 %d 条消息", tag, group_label, group_id, total_inserted)
        return total_inserted

    def _is_at_or_before_watermark(
        self, msg: NormalizedMessage, wm: GroupWatermark
    ) -> bool:
        if wm.last_message_id is not None and msg.message_id == wm.last_message_id:
            return True
        if wm.last_message_seq is not None and msg.message_seq is not None:
            return msg.message_seq <= wm.last_message_seq
        if wm.last_message_time > 0 and msg.timestamp < wm.last_message_time:
            return True
        return self.store.has_message(msg.self_id, msg.group_id, msg.message_id)


# ============================================================================
# 7. LLM 异步批量自动分类器（OpenAI 兼容接口，零第三方依赖）
# ============================================================================


def _extract_json_array(text: str) -> list[dict[str, Any]]:
    """从 LLM 输出中稳健提取 JSON 数组（兼容 Markdown 代码块包裹）。"""
    cleaned = text.strip()
    if cleaned.startswith("```"):
        lines = cleaned.splitlines()
        if lines and lines[0].startswith("```"):
            lines = lines[1:]
        if lines and lines[-1].strip() == "```":
            lines = lines[:-1]
        cleaned = "\n".join(lines).strip()

    try:
        parsed = json.loads(cleaned)
    except json.JSONDecodeError:
        start = cleaned.find("[")
        end = cleaned.rfind("]")
        if start == -1 or end == -1 or end <= start:
            raise ValueError(f"LLM 返回内容不包含合法 JSON 数组: {cleaned[:200]}")
        parsed = json.loads(cleaned[start : end + 1])

    if isinstance(parsed, dict) and isinstance(parsed.get("items"), list):
        parsed = parsed["items"]
    if not isinstance(parsed, list):
        raise ValueError("LLM 返回的 JSON 根节点不是数组")
    return [item for item in parsed if isinstance(item, dict)]


class LLMClassifierWorker:
    """后台异步消费待分类消息，按批调用 OpenAI 兼容接口并写回 SQLite。"""

    def __init__(
        self,
        cfg: LLMConfig,
        store: MessageStore,
        stop_event: asyncio.Event,
    ) -> None:
        self.cfg = cfg
        self.store = store
        self._stop_event = stop_event
        self.logger = logging.getLogger("qq.llm")

    async def run_forever(self) -> None:
        if not self.cfg.enabled:
            return
        if not self.cfg.api_key and "localhost" not in self.cfg.base_url and "127.0.0.1" not in self.cfg.base_url:
            self.logger.warning("LLM 已启用但未配置 api_key，跳过自动分类。")
            return

        self.logger.info(
            "LLM 自动分类器已启动: model=%s, categories=%s, batch_size=%d",
            self.cfg.model,
            list(self.cfg.categories),
            self.cfg.batch_size,
        )
        backoff = self.cfg.poll_interval

        while not self._stop_event.is_set():
            try:
                batch = self.store.fetch_unclassified_messages(
                    limit=self.cfg.batch_size,
                    include_backfilled=self.cfg.classify_backfilled,
                )
                if not batch:
                    await self._wait_or_stop(self.cfg.poll_interval)
                    backoff = self.cfg.poll_interval
                    continue

                # 过滤空文本消息，避免浪费 token
                skipped_ids: list[int] = []
                valid_batch: list[dict[str, Any]] = []
                for row in batch:
                    if not str(row.get("raw_message") or "").strip():
                        skipped_ids.append(int(row["id"]))
                    else:
                        valid_batch.append(row)

                if skipped_ids:
                    self.store.mark_messages_skipped(skipped_ids)
                if not valid_batch:
                    continue

                results = await asyncio.to_thread(self._classify_batch_sync, valid_batch)
                if results:
                    self.store.save_classifications(results)
                    self.logger.info("已完成 %d 条群消息的 LLM 自动分类", len(results))
                backoff = self.cfg.poll_interval
            except asyncio.CancelledError:
                break
            except Exception as exc:
                self.logger.warning("LLM 分类批次失败（%.1fs 后重试）: %s", backoff, exc)
                await self._wait_or_stop(backoff)
                backoff = min(backoff * 2, 60.0)

    async def _wait_or_stop(self, seconds: float) -> None:
        try:
            await asyncio.wait_for(self._stop_event.wait(), timeout=seconds)
        except asyncio.TimeoutError:
            pass

    def _classify_batch_sync(
        self, batch: list[dict[str, Any]]
    ) -> list[tuple[int, str, str, float]]:
        categories_str = "、".join(self.cfg.categories)
        default_system = (
            "你是一个精准的 QQ 群消息分类助手。"
            f"请将每条消息归类到以下唯一分类之一：[{categories_str}]。\n"
            "严格返回 JSON 数组，不要输出任何额外解释或 Markdown 之外的文字，格式如下：\n"
            '[{"id": 123, "category": "分类名", "reason": "不超过20字的简短理由", "confidence": 0.9}]'
        )
        system_prompt = self.cfg.system_prompt or default_system

        user_items = [
            {
                "id": int(row["id"]),
                "group": str(row.get("group_name") or row["group_id"]),
                "sender": str(row.get("sender_name") or row["user_id"]),
                "content": str(row.get("raw_message") or "")[:500],
            }
            for row in batch
        ]
        payload = {
            "model": self.cfg.model,
            "temperature": 0.1,
            "messages": [
                {"role": "system", "content": system_prompt},
                {"role": "user", "content": json.dumps(user_items, ensure_ascii=False)},
            ],
        }

        url = f"{self.cfg.base_url}/chat/completions"
        headers = {
            "Content-Type": "application/json",
            "User-Agent": "qq-group-monitor/1.0",
        }
        if self.cfg.api_key:
            headers["Authorization"] = f"Bearer {self.cfg.api_key}"

        req = urllib.request.Request(
            url,
            data=json.dumps(payload, ensure_ascii=False).encode("utf-8"),
            headers=headers,
            method="POST",
        )
        with urllib.request.urlopen(req, timeout=self.cfg.timeout) as resp:
            resp_data = json.loads(resp.read().decode("utf-8"))

        choices = resp_data.get("choices") or []
        if not choices:
            raise ValueError(f"LLM 返回无 choices: {resp_data}")
        content = str((choices[0].get("message") or {}).get("content") or "")
        parsed_items = _extract_json_array(content)

        allowed_cats = set(self.cfg.categories)
        fallback_cat = "其他" if "其他" in allowed_cats else self.cfg.categories[-1]
        by_id: dict[int, tuple[str, str, float]] = {}
        for item in parsed_items:
            try:
                rid = int(item["id"])
            except (KeyError, TypeError, ValueError):
                continue
            cat = str(item.get("category") or "").strip()
            if cat not in allowed_cats:
                cat = fallback_cat
            reason = str(item.get("reason") or "").strip()[:120]
            try:
                conf = max(0.0, min(1.0, float(item.get("confidence", 0.0))))
            except (TypeError, ValueError):
                conf = 0.0
            by_id[rid] = (cat, reason, conf)

        results: list[tuple[int, str, str, float]] = []
        for row in batch:
            rid = int(row["id"])
            cat, reason, conf = by_id.get(rid, (fallback_cat, "模型未返回该条结果", 0.0))
            results.append((rid, cat, reason, conf))
        return results


# ============================================================================
# 7.5 知乎信息监控器（Playwright 持久化真实浏览器 + 原生 JSON 拦截）
# ============================================================================

ZHIHU_SELF_ID = 0
ZHIHU_GROUP_FOLLOW = 100001
ZHIHU_GROUP_SEARCH = 100002
ZHIHU_GROUP_QUESTION = 100003


def _strip_html(text: str) -> str:
    if not text:
        return ""
    plain = re.sub(r"<[^>]+>", " ", text)
    plain = html.unescape(plain)
    return re.sub(r"\s+", " ", plain).strip()


def _stable_zhihu_msg_id(kind: str, item_id: Any) -> int:
    raw = f"zhihu:{kind}:{item_id}".encode("utf-8")
    return zlib.crc32(raw) & 0x7FFFFFFF


def _ensure_playwright_async(logger: logging.Logger) -> Any:
    """按需导入 playwright.async_api，缺失时自动 pip install playwright。"""
    try:
        return importlib.import_module("playwright.async_api")
    except ImportError:
        logger.info("未检测到 playwright，正在自动安装...")
        subprocess.check_call([sys.executable, "-m", "pip", "install", "playwright"])
        importlib.invalidate_caches()
        return importlib.import_module("playwright.async_api")


def _extract_zhihu_messages(
    resp_url: str, data: Any, group_id: int
) -> list[NormalizedMessage]:
    """从知乎原生 JSON 响应（关注流 / 搜索 / 回答列表）提取标准化消息。"""
    if not isinstance(data, dict):
        return []
    entries = data.get("data")
    if not isinstance(entries, list):
        return []

    results: list[NormalizedMessage] = []
    now = int(time.time())

    for entry in entries:
        if not isinstance(entry, dict):
            continue
        obj = entry.get("target") or entry.get("object") or entry
        if not isinstance(obj, dict):
            continue

        obj_type = str(obj.get("type") or entry.get("type") or "").lower()
        item_id = obj.get("id") or obj.get("token")
        if item_id is None:
            continue

        title = ""
        link = ""
        body_raw = ""
        author_obj = obj.get("author") or {}
        author_name = str(author_obj.get("name") or "知乎用户") if isinstance(author_obj, dict) else "知乎用户"
        ts = int(obj.get("updated_time") or obj.get("created_time") or obj.get("created") or now)

        if obj_type == "answer":
            q = obj.get("question") or {}
            q_id = q.get("id") if isinstance(q, dict) else ""
            title = _strip_html(str(q.get("title") or obj.get("title") or ""))
            body_raw = str(obj.get("excerpt") or obj.get("content") or "")
            link = f"https://www.zhihu.com/question/{q_id}/answer/{item_id}" if q_id else f"https://www.zhihu.com/answer/{item_id}"
        elif obj_type == "question":
            title = _strip_html(str(obj.get("title") or ""))
            body_raw = str(obj.get("excerpt") or obj.get("detail") or "")
            link = f"https://www.zhihu.com/question/{item_id}"
        elif obj_type == "article":
            title = _strip_html(str(obj.get("title") or ""))
            body_raw = str(obj.get("excerpt") or obj.get("content") or "")
            link = f"https://zhuanlan.zhihu.com/p/{item_id}"
        elif obj_type == "pin":
            title = "知乎想法"
            body_raw = str(obj.get("excerpt_title") or obj.get("content_html") or "")
            link = f"https://www.zhihu.com/pin/{item_id}"
        else:
            continue

        excerpt = _strip_html(body_raw)[:350]
        if not title and not excerpt:
            continue

        prefix = f"【{title}】" if title else ""
        raw_text = f"{prefix}{excerpt} ({link})".strip()
        results.append(
            NormalizedMessage(
                self_id=ZHIHU_SELF_ID,
                group_id=group_id,
                message_id=_stable_zhihu_msg_id(obj_type, item_id),
                message_seq=None,
                user_id=0,
                sender_name=author_name,
                raw_message=raw_text,
                message_json=json.dumps(
                    {"source": "zhihu", "type": obj_type, "title": title, "url": link, "api": resp_url},
                    ensure_ascii=False,
                ),
                timestamp=ts,
                is_backfilled=False,
            )
        )
    return results


class ZhihuMonitor:
    """基于 Playwright 持久化浏览器的知乎关注流 + 关键词搜索监控器。"""

    def __init__(
        self,
        cfg: ZhihuConfig,
        store: MessageStore,
        stop_event: asyncio.Event,
    ) -> None:
        self.cfg = cfg
        self.store = store
        self._stop_event = stop_event
        self.logger = logging.getLogger("zhihu")

    async def run_forever(self) -> None:
        if not self.cfg.enabled:
            return

        # 在 groups 表注册知乎虚拟群，便于网页端筛选与展示
        self.store.upsert_groups(
            ZHIHU_SELF_ID,
            [
                {"group_id": ZHIHU_GROUP_FOLLOW, "group_name": "知乎·关注动态", "member_count": 0},
                {"group_id": ZHIHU_GROUP_SEARCH, "group_name": "知乎·关键词搜索", "member_count": 0},
                {"group_id": ZHIHU_GROUP_QUESTION, "group_name": "知乎·重点问题", "member_count": 0},
            ],
        )

        try:
            pw_api = await asyncio.to_thread(_ensure_playwright_async, self.logger)
        except Exception as exc:
            self.logger.error("初始化 Playwright 失败，知乎监控已跳过: %s", exc)
            return

        self.cfg.profile_dir.mkdir(parents=True, exist_ok=True)
        self.logger.info(
            "知乎监控已启动：keywords=%s, follow=%s, headless=%s",
            list(self.cfg.keywords),
            self.cfg.follow_enabled,
            self.cfg.headless,
        )

        async with pw_api.async_playwright() as p:
            context = await self._launch_browser_context(p)
            try:
                page = context.pages[0] if context.pages else await context.new_page()
                current_group_id = [ZHIHU_GROUP_FOLLOW]

                async def on_response(response: Any) -> None:
                    url = response.url
                    if response.status != 200:
                        return
                    if not any(
                        pat in url
                        for pat in (
                            "/api/v3/moments",
                            "/api/v3/feed/topstory/follow",
                            "/api/v4/search_v3",
                            "/api/v4/questions/",
                        )
                    ):
                        return
                    try:
                        data = await response.json()
                    except Exception:
                        return
                    msgs = _extract_zhihu_messages(url, data, current_group_id[0])
                    if msgs:
                        inserted = self.store.save_messages(msgs)
                        if inserted > 0:
                            self.logger.info("[知乎] 捕获新内容 %d 条 (source=%d)", inserted, current_group_id[0])

                page.on("response", lambda resp: asyncio.create_task(on_response(resp)))

                # 首次检查登录态
                await self._ensure_logged_in(page)

                while not self._stop_event.is_set():
                    try:
                        # 1. 刷关注动态
                        if self.cfg.follow_enabled:
                            current_group_id[0] = ZHIHU_GROUP_FOLLOW
                            await page.goto("https://www.zhihu.com/follow", wait_until="domcontentloaded", timeout=30000)
                            await self._gentle_scroll(page, steps=2)

                        # 2. 关键词搜索新内容（按时间排序）
                        for kw in self.cfg.keywords:
                            if self._stop_event.is_set():
                                break
                            current_group_id[0] = ZHIHU_GROUP_SEARCH
                            search_url = f"https://www.zhihu.com/search?type=content&q={quote(kw)}&sort=created_time"
                            self.logger.info("[知乎] 正在搜索关键词: %s", kw)
                            await page.goto(search_url, wait_until="domcontentloaded", timeout=30000)
                            await self._gentle_scroll(page, steps=2)
                            await self._wait_or_stop(random.uniform(4.0, 8.0))

                        # 3. 重点问题页
                        for q_url in self.cfg.question_urls:
                            if self._stop_event.is_set():
                                break
                            current_group_id[0] = ZHIHU_GROUP_QUESTION
                            await page.goto(q_url, wait_until="domcontentloaded", timeout=30000)
                            await self._gentle_scroll(page, steps=2)
                            await self._wait_or_stop(random.uniform(4.0, 8.0))
                    except asyncio.CancelledError:
                        break
                    except Exception as exc:
                        self.logger.warning("[知乎] 本轮巡检异常: %s", exc)

                    sleep_sec = random.uniform(self.cfg.poll_interval_min, self.cfg.poll_interval_max)
                    self.logger.info("[知乎] 本轮巡检完成，%.0f 秒后进行下一轮...", sleep_sec)
                    await self._wait_or_stop(sleep_sec)
            finally:
                await context.close()

    async def _launch_browser_context(self, p: Any) -> Any:
        launch_args = ["--disable-blink-features=AutomationControlled"]
        # 优先复用本机已安装的 Edge / Chrome，免去下载 200MB Chromium
        for channel in ("msedge", "chrome", None):
            try:
                kwargs: dict[str, Any] = {
                    "user_data_dir": str(self.cfg.profile_dir.resolve()),
                    "headless": self.cfg.headless,
                    "args": launch_args,
                    "viewport": {"width": 1280, "height": 860},
                }
                if channel:
                    kwargs["channel"] = channel
                ctx = await p.chromium.launch_persistent_context(**kwargs)
                self.logger.info("[知乎] 已启动持久化浏览器 (channel=%s)", channel or "chromium")
                return ctx
            except Exception:
                continue
        raise RuntimeError("无法启动 Edge/Chrome/Chromium，请执行: playwright install chromium")

    async def _ensure_logged_in(self, page: Any) -> None:
        await page.goto("https://www.zhihu.com/follow", wait_until="domcontentloaded", timeout=30000)
        await asyncio.sleep(2.0)
        if "signin" in page.url.lower():
            self.logger.warning(
                "[知乎] 检测到未登录，请在弹出的浏览器窗口中扫码/登录知乎（登录态将持久化保存到 %s）...",
                self.cfg.profile_dir,
            )
            deadline = time.monotonic() + 300.0
            while time.monotonic() < deadline and not self._stop_event.is_set():
                if "signin" not in page.url.lower():
                    self.logger.info("[知乎] 登录成功，开始自动巡检。")
                    return
                await asyncio.sleep(2.0)

    async def _gentle_scroll(self, page: Any, steps: int = 2) -> None:
        for _ in range(steps):
            if self._stop_event.is_set():
                return
            await asyncio.sleep(random.uniform(2.0, 3.5))
            try:
                await page.mouse.wheel(0, random.randint(600, 1000))
            except Exception:
                break

    async def _wait_or_stop(self, seconds: float) -> None:
        try:
            await asyncio.wait_for(self._stop_event.wait(), timeout=seconds)
        except asyncio.TimeoutError:
            pass


# ============================================================================
# 7.6 GitHub Issues / PR / Discussions 与回复监控器（零第三方依赖）
# ============================================================================

GITHUB_SELF_ID = 0
GITHUB_GROUP_ISSUES = 200001
GITHUB_GROUP_DISCUSSIONS = 200002


def _parse_iso8601(ts_str: str) -> int:
    if not ts_str:
        return int(time.time())
    try:
        return int(datetime.fromisoformat(ts_str.replace("Z", "+00:00")).timestamp())
    except Exception:
        return int(time.time())


def _stable_github_msg_id(repo: str, kind: str, item_id: Any) -> int:
    raw = f"github:{repo}:{kind}:{item_id}".encode("utf-8")
    return zlib.crc32(raw) & 0x7FFFFFFF


def _compact_md_text(text: str, max_len: int = 380) -> str:
    if not text:
        return ""
    cleaned = re.sub(r"\s+", " ", text).strip()
    return cleaned[:max_len]


class GitHubMonitor:
    """定时拉取指定 GitHub 仓库的 Issues/PR、Discussions 及其最新回复并写入统一数据库。"""

    def __init__(
        self,
        cfg: GitHubConfig,
        store: MessageStore,
        stop_event: asyncio.Event,
    ) -> None:
        self.cfg = cfg
        self.store = store
        self._stop_event = stop_event
        self.logger = logging.getLogger("github")
        self._token: Optional[str] = None

    def _resolve_token_sync(self) -> str:
        if self.cfg.token:
            return self.cfg.token
        env_tok = (os.getenv("GITHUB_TOKEN") or os.getenv("GH_TOKEN") or "").strip()
        if env_tok:
            return env_tok
        if self.cfg.use_gh_cli:
            try:
                out = subprocess.check_output(
                    ["gh", "auth", "token"],
                    stderr=subprocess.DEVNULL,
                    timeout=10.0,
                    text=True,
                ).strip()
                if out:
                    return out
            except Exception:
                pass
        return ""

    async def run_forever(self) -> None:
        if not self.cfg.enabled or not self.cfg.repos:
            return

        self.store.upsert_groups(
            GITHUB_SELF_ID,
            [
                {"group_id": GITHUB_GROUP_ISSUES, "group_name": "GitHub·Issues与回复", "member_count": 0},
                {"group_id": GITHUB_GROUP_DISCUSSIONS, "group_name": "GitHub·Discussions与回复", "member_count": 0},
            ],
        )

        self._token = await asyncio.to_thread(self._resolve_token_sync)
        self.logger.info(
            "GitHub 监控已启动：repos=%s, auth=%s, interval=%.0fs",
            list(self.cfg.repos),
            "token/gh-cli" if self._token else "anonymous",
            self.cfg.poll_interval,
        )

        while not self._stop_event.is_set():
            total_inserted = 0
            for repo in self.cfg.repos:
                if self._stop_event.is_set():
                    break
                try:
                    msgs = await asyncio.to_thread(self._poll_repo_sync, repo)
                    if msgs:
                        total_inserted += self.store.save_messages(msgs)
                except Exception as exc:
                    self.logger.warning("[GitHub] 仓库 %s 巡检异常: %s", repo, exc)

            if total_inserted > 0:
                self.logger.info("[GitHub] 本轮新增 %d 条帖子/回复", total_inserted)

            try:
                await asyncio.wait_for(self._stop_event.wait(), timeout=self.cfg.poll_interval)
            except asyncio.TimeoutError:
                pass

    def _request_json(self, url: str, method: str = "GET", payload: Optional[dict[str, Any]] = None) -> Any:
        headers = {
            "Accept": "application/vnd.github+json",
            "User-Agent": "qq-group-monitor/1.0",
        }
        if self._token:
            headers["Authorization"] = f"Bearer {self._token}"
        data_bytes = None
        if payload is not None:
            headers["Content-Type"] = "application/json"
            data_bytes = json.dumps(payload, ensure_ascii=False).encode("utf-8")

        req = urllib.request.Request(url, data=data_bytes, headers=headers, method=method)
        with urllib.request.urlopen(req, timeout=30.0) as resp:
            return json.loads(resp.read().decode("utf-8"))

    def _poll_repo_sync(self, repo: str) -> list[NormalizedMessage]:
        collected: list[NormalizedMessage] = []
        if self.cfg.include_issues:
            collected.extend(self._fetch_issues_and_comments(repo))
        if self.cfg.include_discussions:
            collected.extend(self._fetch_discussions_and_replies(repo))
        return collected

    def _fetch_issues_and_comments(self, repo: str) -> list[NormalizedMessage]:
        msgs: list[NormalizedMessage] = []
        n = self.cfg.per_page

        # 1. 最新 Issues / PR 主帖
        issues_url = f"https://api.github.com/repos/{repo}/issues?state=all&sort=updated&direction=desc&per_page={n}"
        issues = self._request_json(issues_url)
        issue_title_by_num: dict[str, str] = {}
        if isinstance(issues, list):
            for it in issues:
                if not isinstance(it, dict) or it.get("id") is None:
                    continue
                num = str(it.get("number") or "")
                title = str(it.get("title") or "").strip()
                if num and title:
                    issue_title_by_num[num] = title
                kind_tag = "PR" if "pull_request" in it else "Issue"
                user = (it.get("user") or {}).get("login") or "github"
                body = _compact_md_text(str(it.get("body") or ""))
                html_url = str(it.get("html_url") or "")
                ts = _parse_iso8601(str(it.get("created_at") or it.get("updated_at") or ""))
                raw_text = f"【{repo} {kind_tag} #{num}: {title}】{body} ({html_url})".strip()
                msgs.append(
                    NormalizedMessage(
                        self_id=GITHUB_SELF_ID,
                        group_id=GITHUB_GROUP_ISSUES,
                        message_id=_stable_github_msg_id(repo, "issue", it["id"]),
                        message_seq=None,
                        user_id=0,
                        sender_name=str(user),
                        raw_message=raw_text,
                        message_json=json.dumps(
                            {"source": "github", "repo": repo, "kind": kind_tag.lower(), "number": num, "url": html_url},
                            ensure_ascii=False,
                        ),
                        timestamp=ts,
                        is_backfilled=False,
                    )
                )

        # 2. 最新 Issue / PR 回复 (comments)
        comments_url = f"https://api.github.com/repos/{repo}/issues/comments?sort=updated&direction=desc&per_page={n}"
        comments = self._request_json(comments_url)
        if isinstance(comments, list):
            for cm in comments:
                if not isinstance(cm, dict) or cm.get("id") is None:
                    continue
                issue_api_url = str(cm.get("issue_url") or "")
                num = issue_api_url.rstrip("/").split("/")[-1] if "/" in issue_api_url else ""
                title = issue_title_by_num.get(num, "")
                title_part = f": {title}" if title else ""
                user = (cm.get("user") or {}).get("login") or "github"
                body = _compact_md_text(str(cm.get("body") or ""))
                html_url = str(cm.get("html_url") or "")
                ts = _parse_iso8601(str(cm.get("updated_at") or cm.get("created_at") or ""))
                raw_text = f"【{repo} 回复 #{num}{title_part}】{body} ({html_url})".strip()
                msgs.append(
                    NormalizedMessage(
                        self_id=GITHUB_SELF_ID,
                        group_id=GITHUB_GROUP_ISSUES,
                        message_id=_stable_github_msg_id(repo, "issue_comment", cm["id"]),
                        message_seq=None,
                        user_id=0,
                        sender_name=str(user),
                        raw_message=raw_text,
                        message_json=json.dumps(
                            {"source": "github", "repo": repo, "kind": "issue_comment", "number": num, "url": html_url},
                            ensure_ascii=False,
                        ),
                        timestamp=ts,
                        is_backfilled=False,
                    )
                )
        return msgs

    def _fetch_discussions_and_replies(self, repo: str) -> list[NormalizedMessage]:
        """优先使用 GraphQL 一次性拉取 Discussions 主帖、一级评论与二级回复；无 Token 时回退 REST。"""
        if "/" not in repo:
            return []
        owner, name = repo.split("/", 1)
        n = min(25, self.cfg.per_page)

        if self._token:
            query = """
            query($owner: String!, $name: String!, $first: Int!) {
              repository(owner: $owner, name: $name) {
                discussions(first: $first, orderBy: {field: UPDATED_AT, direction: DESC}) {
                  nodes {
                    databaseId
                    number
                    title
                    url
                    bodyText
                    createdAt
                    updatedAt
                    author { login }
                    comments(last: 10) {
                      nodes {
                        databaseId
                        url
                        bodyText
                        createdAt
                        updatedAt
                        author { login }
                        replies(last: 10) {
                          nodes {
                            databaseId
                            url
                            bodyText
                            createdAt
                            updatedAt
                            author { login }
                          }
                        }
                      }
                    }
                  }
                }
              }
            }
            """
            resp = self._request_json(
                "https://api.github.com/graphql",
                method="POST",
                payload={"query": query, "variables": {"owner": owner, "name": name, "first": n}},
            )
            nodes = (
                ((resp.get("data") or {}).get("repository") or {}).get("discussions") or {}
            ).get("nodes") or []
            msgs: list[NormalizedMessage] = []
            for d in nodes:
                if not isinstance(d, dict) or d.get("databaseId") is None:
                    continue
                num = str(d.get("number") or "")
                title = str(d.get("title") or "").strip()
                d_url = str(d.get("url") or "")
                d_user = (d.get("author") or {}).get("login") or "github"
                d_body = _compact_md_text(str(d.get("bodyText") or ""))
                d_ts = _parse_iso8601(str(d.get("createdAt") or d.get("updatedAt") or ""))
                msgs.append(
                    NormalizedMessage(
                        self_id=GITHUB_SELF_ID,
                        group_id=GITHUB_GROUP_DISCUSSIONS,
                        message_id=_stable_github_msg_id(repo, "discussion", d["databaseId"]),
                        message_seq=None,
                        user_id=0,
                        sender_name=str(d_user),
                        raw_message=f"【{repo} Discussion #{num}: {title}】{d_body} ({d_url})".strip(),
                        message_json=json.dumps(
                            {"source": "github", "repo": repo, "kind": "discussion", "number": num, "url": d_url},
                            ensure_ascii=False,
                        ),
                        timestamp=d_ts,
                        is_backfilled=False,
                    )
                )

                comments = ((d.get("comments") or {}).get("nodes")) or []
                for c in comments:
                    if not isinstance(c, dict) or c.get("databaseId") is None:
                        continue
                    c_user = (c.get("author") or {}).get("login") or "github"
                    c_body = _compact_md_text(str(c.get("bodyText") or ""))
                    c_url = str(c.get("url") or d_url)
                    c_ts = _parse_iso8601(str(c.get("updatedAt") or c.get("createdAt") or ""))
                    msgs.append(
                        NormalizedMessage(
                            self_id=GITHUB_SELF_ID,
                            group_id=GITHUB_GROUP_DISCUSSIONS,
                            message_id=_stable_github_msg_id(repo, "discussion_comment", c["databaseId"]),
                            message_seq=None,
                            user_id=0,
                            sender_name=str(c_user),
                            raw_message=f"【{repo} Discussion回复 #{num}: {title}】{c_body} ({c_url})".strip(),
                            message_json=json.dumps(
                                {"source": "github", "repo": repo, "kind": "discussion_comment", "number": num, "url": c_url},
                                ensure_ascii=False,
                            ),
                            timestamp=c_ts,
                            is_backfilled=False,
                        )
                    )

                    replies = ((c.get("replies") or {}).get("nodes")) or []
                    for r in replies:
                        if not isinstance(r, dict) or r.get("databaseId") is None:
                            continue
                        r_user = (r.get("author") or {}).get("login") or "github"
                        r_body = _compact_md_text(str(r.get("bodyText") or ""))
                        r_url = str(r.get("url") or c_url)
                        r_ts = _parse_iso8601(str(r.get("updatedAt") or r.get("createdAt") or ""))
                        msgs.append(
                            NormalizedMessage(
                                self_id=GITHUB_SELF_ID,
                                group_id=GITHUB_GROUP_DISCUSSIONS,
                                message_id=_stable_github_msg_id(repo, "discussion_reply", r["databaseId"]),
                                message_seq=None,
                                user_id=0,
                                sender_name=str(r_user),
                                raw_message=f"【{repo} Discussion楼中楼 #{num}: {title}】{r_body} ({r_url})".strip(),
                                message_json=json.dumps(
                                    {"source": "github", "repo": repo, "kind": "discussion_reply", "number": num, "url": r_url},
                                    ensure_ascii=False,
                                ),
                                timestamp=r_ts,
                                is_backfilled=False,
                            )
                        )
            return msgs

        # 无 Token 时回退 REST Discussions 列表
        rest_url = f"https://api.github.com/repos/{repo}/discussions?per_page={n}"
        discussions = self._request_json(rest_url)
        msgs = []
        if isinstance(discussions, list):
            for d in discussions:
                if not isinstance(d, dict) or d.get("id") is None:
                    continue
                num = str(d.get("number") or "")
                title = str(d.get("title") or "").strip()
                d_url = str(d.get("html_url") or "")
                d_user = (d.get("user") or {}).get("login") or "github"
                d_body = _compact_md_text(str(d.get("body") or ""))
                d_ts = _parse_iso8601(str(d.get("created_at") or d.get("updated_at") or ""))
                msgs.append(
                    NormalizedMessage(
                        self_id=GITHUB_SELF_ID,
                        group_id=GITHUB_GROUP_DISCUSSIONS,
                        message_id=_stable_github_msg_id(repo, "discussion", d["id"]),
                        message_seq=None,
                        user_id=0,
                        sender_name=str(d_user),
                        raw_message=f"【{repo} Discussion #{num}: {title}】{d_body} ({d_url})".strip(),
                        message_json=json.dumps(
                            {"source": "github", "repo": repo, "kind": "discussion", "number": num, "url": d_url},
                            ensure_ascii=False,
                        ),
                        timestamp=d_ts,
                        is_backfilled=False,
                    )
                )
        return msgs


# ============================================================================
# 8. 内置轻量本地网页查看界面（零外部依赖，SQLite 只读查询 + CSV 导出）
# ============================================================================

WEB_VIEWER_HTML = """<!DOCTYPE html>
<html lang="zh-CN">
<head>
<meta charset="UTF-8" />
<meta name="viewport" content="width=device-width, initial-scale=1.0" />
<title>QQ 群消息监控面板</title>
<style>
  :root { --bg:#f5f7fb; --card:#fff; --border:#e2e8f0; --text:#1e293b; --muted:#64748b; --primary:#2563eb; --backfill:#d97706; }
  * { box-sizing: border-box; }
  body { margin:0; font-family:-apple-system,BlinkMacSystemFont,"Segoe UI",Roboto,"PingFang SC","Microsoft YaHei",sans-serif; background:var(--bg); color:var(--text); }
  header { background:var(--card); border-bottom:1px solid var(--border); padding:14px 20px; display:flex; flex-wrap:wrap; align-items:center; justify-content:space-between; gap:12px; position:sticky; top:0; z-index:10; }
  header h1 { margin:0; font-size:18px; }
  .stats { font-size:13px; color:var(--muted); display:flex; align-items:center; gap:14px; }
  main { max-width:1280px; margin:16px auto; padding:0 16px 32px; }
  .toolbar { background:var(--card); border:1px solid var(--border); border-radius:10px; padding:12px; display:flex; flex-wrap:wrap; gap:10px; align-items:center; margin-bottom:14px; }
  select, input[type="text"] { height:34px; padding:0 10px; border:1px solid var(--border); border-radius:6px; font-size:13px; background:#fff; color:var(--text); }
  input[type="text"] { min-width:220px; flex:1; }
  button { height:34px; padding:0 14px; border:none; border-radius:6px; font-size:13px; cursor:pointer; background:var(--primary); color:#fff; }
  button.secondary { background:#e2e8f0; color:var(--text); }
  button:disabled { opacity:.5; cursor:not-allowed; }
  label.check { font-size:13px; color:var(--muted); display:flex; align-items:center; gap:5px; cursor:pointer; user-select:none; }
  .table-wrap { background:var(--card); border:1px solid var(--border); border-radius:10px; overflow-x:auto; }
  table { width:100%; border-collapse:collapse; font-size:13px; }
  th, td { padding:10px 12px; border-bottom:1px solid var(--border); text-align:left; vertical-align:top; }
  th { background:#f8fafc; color:var(--muted); font-weight:600; white-space:nowrap; }
  tr:last-child td { border-bottom:none; }
  .mono { font-family:ui-monospace,SFMono-Regular,Menlo,Consolas,monospace; font-size:12px; color:var(--muted); white-space:nowrap; }
  .msg-text { white-space:pre-wrap; word-break:break-word; max-width:620px; line-height:1.5; }
  .badge { display:inline-block; padding:2px 7px; border-radius:999px; font-size:11px; font-weight:600; white-space:nowrap; }
  .badge.live { background:#dbeafe; color:#1d4ed8; }
  .badge.backfill { background:#fef3c7; color:var(--backfill); }
  .badge.cat { background:#ede9fe; color:#6d28d9; cursor:help; }
  .badge.uncat { background:#f1f5f9; color:var(--muted); }
  .pager { margin-top:14px; display:flex; align-items:center; justify-content:space-between; font-size:13px; color:var(--muted); }
  .empty { text-align:center; padding:36px; color:var(--muted); }
</style>
</head>
<body>
<header>
  <h1>QQ 群消息监控面板</h1>
  <div class="stats">
    <span id="statSummary">加载中...</span>
    <label class="check"><input type="checkbox" id="autoRefresh" checked /> 每5秒自动刷新</label>
    <button class="secondary" id="qrBtn">登录二维码</button>
    <button class="secondary" id="exportBtn">导出 CSV</button>
  </div>
</header>
<div id="qrBox" style="display:none;max-width:1280px;margin:12px auto 0;padding:0 16px;">
  <div style="background:#fff;border:1px solid var(--border);border-radius:10px;padding:14px;display:flex;align-items:center;gap:16px;flex-wrap:wrap;">
    <img id="qrImg" alt="登录二维码" style="width:220px;height:220px;image-rendering:pixelated;border:1px solid var(--border);border-radius:6px;background:#fff;" />
    <div style="font-size:13px;color:var(--muted);line-height:1.8;">
      <div style="font-weight:600;color:var(--text);">高清登录二维码（未失真）</div>
      <div id="qrHint">请用手机 QQ / TIM 扫码授权登录</div>
      <div style="margin-top:8px;display:flex;gap:8px;">
        <button class="secondary" id="qrRefreshBtn">刷新二维码</button>
        <button class="secondary" id="qrCloseBtn">隐藏</button>
      </div>
    </div>
  </div>
</div>
<main>
  <div class="toolbar">
    <select id="qqSelect"><option value="">全部 QQ 号</option></select>
    <select id="groupSelect"><option value="">全部群</option></select>
    <select id="catSelect"><option value="">全部分类</option></select>
    <input type="text" id="keywordInput" placeholder="搜索消息内容或发送者昵称..." />
    <label class="check"><input type="checkbox" id="backfillOnly" /> 仅看补抓消息</label>
    <button id="searchBtn">查询</button>
  </div>
  <div class="table-wrap">
    <table>
      <thead>
        <tr>
          <th>时间</th>
          <th>群</th>
          <th>发送者</th>
          <th>来源</th>
          <th>分类</th>
          <th>消息内容</th>
        </tr>
      </thead>
      <tbody id="msgBody"><tr><td colspan="6" class="empty">正在加载...</td></tr></tbody>
    </table>
  </div>
  <div class="pager">
    <span id="pageInfo">-</span>
    <div style="display:flex;gap:8px;">
      <button class="secondary" id="prevBtn">上一页</button>
      <button class="secondary" id="nextBtn">下一页</button>
    </div>
  </div>
</main>
<script>
const state = { meta: { accounts: [], groups: [], total_messages: 0 }, limit: 50, offset: 0, total: 0 };
const $ = id => document.getElementById(id);

function esc(s) {
  return String(s ?? "").replace(/[&<>"']/g, c => ({ "&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;","'":"&#39;" }[c]));
}
function fmtTime(ts) {
  if (!ts) return "-";
  const d = new Date(ts * 1000);
  const p = n => String(n).padStart(2, "0");
  return `${d.getFullYear()}-${p(d.getMonth()+1)}-${p(d.getDate())} ${p(d.getHours())}:${p(d.getMinutes())}:${p(d.getSeconds())}`;
}
function buildQuery(includePaging = true) {
  const params = new URLSearchParams();
  if ($("qqSelect").value) params.set("self_id", $("qqSelect").value);
  if ($("groupSelect").value) params.set("group_id", $("groupSelect").value);
  if ($("catSelect").value) params.set("category", $("catSelect").value);
  if ($("keywordInput").value.trim()) params.set("q", $("keywordInput").value.trim());
  if ($("backfillOnly").checked) params.set("backfill", "1");
  if (includePaging) {
    params.set("limit", String(state.limit));
    params.set("offset", String(state.offset));
  }
  return params.toString();
}
function renderGroupOptions() {
  const qq = $("qqSelect").value;
  const current = $("groupSelect").value;
  const groups = state.meta.groups.filter(g => !qq || String(g.self_id) === qq);
  $("groupSelect").innerHTML = '<option value="">全部群</option>' + groups.map(g =>
    `<option value="${g.group_id}">${esc(g.group_name || g.group_id)} (${g.group_id}) [${g.msg_count}]</option>`
  ).join("");
  if (groups.some(g => String(g.group_id) === current)) $("groupSelect").value = current;
}
async function loadMeta() {
  const res = await fetch("/api/meta");
  state.meta = await res.json();
  $("statSummary").textContent = `总消息 ${state.meta.total_messages} 条 · 监控群 ${state.meta.groups.length} 个`;
  const currentQQ = $("qqSelect").value;
  $("qqSelect").innerHTML = '<option value="">全部 QQ 号</option>' + state.meta.accounts.map(a =>
    `<option value="${a.self_id}">${a.self_id}</option>`
  ).join("");
  if (state.meta.accounts.some(a => String(a.self_id) === currentQQ)) $("qqSelect").value = currentQQ;

  const currentCat = $("catSelect").value;
  const cats = state.meta.categories || [];
  $("catSelect").innerHTML = '<option value="">全部分类</option><option value="__unclassified__">未分类</option>' + cats.map(c =>
    `<option value="${esc(c.category)}">${esc(c.category)} [${c.cnt}]</option>`
  ).join("");
  if (currentCat === "__unclassified__" || cats.some(c => c.category === currentCat)) $("catSelect").value = currentCat;
  renderGroupOptions();
}
async function loadMessages() {
  const res = await fetch("/api/messages?" + buildQuery(true));
  const data = await res.json();
  state.total = data.total;
  const rows = data.items || [];
  if (!rows.length) {
    $("msgBody").innerHTML = '<tr><td colspan="6" class="empty">暂无符合条件的消息</td></tr>';
  } else {
    $("msgBody").innerHTML = rows.map(m => `
      <tr>
        <td class="mono">${fmtTime(m.timestamp)}</td>
        <td><div>${esc(m.group_name || m.group_id)}</div><div class="mono">${m.group_id}</div></td>
        <td><div>${esc(m.sender_name)}</div><div class="mono">${m.user_id}</div></td>
        <td><span class="badge ${m.is_backfilled ? "backfill" : "live"}">${m.is_backfilled ? "补抓" : "实时"}</span></td>
        <td>${m.category ? `<span class="badge cat" title="${esc(m.category_reason || "")}">${esc(m.category)}</span>` : '<span class="badge uncat">未分类</span>'}</td>
        <td class="msg-text">${esc(m.raw_message)}</td>
      </tr>
    `).join("");
  }
  const start = state.total ? state.offset + 1 : 0;
  const end = Math.min(state.offset + state.limit, state.total);
  $("pageInfo").textContent = `第 ${start}-${end} 条 / 共 ${state.total} 条`;
  $("prevBtn").disabled = state.offset <= 0;
  $("nextBtn").disabled = state.offset + state.limit >= state.total;
}
async function refreshAll() {
  try { await loadMeta(); await loadMessages(); } catch (e) { console.error(e); }
}
$("qqSelect").addEventListener("change", () => { renderGroupOptions(); state.offset = 0; loadMessages(); });
$("groupSelect").addEventListener("change", () => { state.offset = 0; loadMessages(); });
$("catSelect").addEventListener("change", () => { state.offset = 0; loadMessages(); });
$("backfillOnly").addEventListener("change", () => { state.offset = 0; loadMessages(); });
$("searchBtn").addEventListener("click", () => { state.offset = 0; loadMessages(); });
$("keywordInput").addEventListener("keydown", e => { if (e.key === "Enter") { state.offset = 0; loadMessages(); } });
$("prevBtn").addEventListener("click", () => { state.offset = Math.max(0, state.offset - state.limit); loadMessages(); });
$("nextBtn").addEventListener("click", () => { if (state.offset + state.limit < state.total) { state.offset += state.limit; loadMessages(); } });
$("exportBtn").addEventListener("click", () => { window.location.href = "/api/export?" + buildQuery(false); });
function refreshQr() {
  const qq = $("qqSelect").value;
  $("qrImg").src = "/api/qrcode?qq=" + encodeURIComponent(qq) + "&t=" + Date.now();
}
$("qrBtn").addEventListener("click", () => { $("qrBox").style.display = "block"; refreshQr(); });
$("qrRefreshBtn").addEventListener("click", refreshQr);
$("qrCloseBtn").addEventListener("click", () => { $("qrBox").style.display = "none"; });
refreshAll();
setInterval(() => { if ($("autoRefresh").checked && state.offset === 0) refreshAll(); }, 5000);
</script>
</body>
</html>
"""


class LocalWebViewer:
    """基于标准库 ThreadingHTTPServer 的本地只读网页查看器。"""

    def __init__(
        self,
        db_path: Path,
        web_cfg: WebConfig,
        logger: logging.Logger,
        qr_search_roots: tuple[Path, ...] = (),
    ) -> None:
        self.db_path = db_path
        self.web_cfg = web_cfg
        self.logger = logger
        self.qr_search_roots = qr_search_roots
        self._server: Optional[ThreadingHTTPServer] = None
        self._thread: Optional[threading.Thread] = None

    def _find_qr_file(self, qq: str) -> Optional[Path]:
        candidates: list[Path] = []
        for root in self.qr_search_roots:
            if not root.exists():
                continue
            if qq.isdigit():
                for rel in (
                    Path("accounts") / qq / "napcat" / "cache" / "qrcode.png",
                    Path("accounts") / qq / "qr-0.png",
                ):
                    p = root / rel
                    if p.is_file():
                        candidates.append(p)
            else:
                for pat in ("qrcode.png", "qr-0.png"):
                    candidates.extend(p for p in root.rglob(pat) if p.is_file())
        if not candidates:
            return None
        return max(candidates, key=lambda p: p.stat().st_mtime)

    def start(self) -> None:
        db_path = self.db_path
        find_qr_file = self._find_qr_file

        def _build_where(qs: dict[str, list[str]]) -> tuple[str, list[Any]]:
            clauses: list[str] = []
            params: list[Any] = []
            if qs.get("self_id") and qs["self_id"][0].isdigit():
                clauses.append("m.self_id = ?")
                params.append(int(qs["self_id"][0]))
            if qs.get("group_id") and qs["group_id"][0].isdigit():
                clauses.append("m.group_id = ?")
                params.append(int(qs["group_id"][0]))
            if qs.get("backfill") and qs["backfill"][0] == "1":
                clauses.append("m.is_backfilled = 1")
            if qs.get("category") and qs["category"][0].strip():
                cat_val = qs["category"][0].strip()
                if cat_val == "__unclassified__":
                    clauses.append("m.category = ''")
                else:
                    clauses.append("m.category = ?")
                    params.append(cat_val)
            if qs.get("q") and qs["q"][0].strip():
                kw = f"%{qs['q'][0].strip()}%"
                clauses.append("(m.raw_message LIKE ? OR m.sender_name LIKE ?)")
                params.extend([kw, kw])
            where_sql = f"WHERE {' AND '.join(clauses)}" if clauses else ""
            return where_sql, params

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, format: str, *args: Any) -> None:
                return  # 静默 HTTP 访问日志，避免刷屏

            def _open_ro(self) -> sqlite3.Connection:
                conn = sqlite3.connect(str(db_path), timeout=10.0)
                conn.row_factory = sqlite3.Row
                return conn

            def _send_bytes(self, body: bytes, content_type: str, status: int = 200, extra_headers: Optional[dict[str, str]] = None) -> None:
                self.send_response(status)
                self.send_header("Content-Type", content_type)
                self.send_header("Content-Length", str(len(body)))
                if extra_headers:
                    for k, v in extra_headers.items():
                        self.send_header(k, v)
                self.end_headers()
                self.wfile.write(body)

            def _send_json(self, payload: Any, status: int = 200) -> None:
                body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
                self._send_bytes(body, "application/json; charset=utf-8", status=status)

            def do_GET(self) -> None:
                parsed = urlparse(self.path)
                path = parsed.path
                qs = parse_qs(parsed.query)

                if path == "/":
                    self._send_bytes(WEB_VIEWER_HTML.encode("utf-8"), "text/html; charset=utf-8")
                    return

                if path == "/api/qrcode":
                    qq = (qs.get("qq") or [""])[0].strip()
                    qr_file = find_qr_file(qq)
                    if qr_file is None:
                        self._send_json({"error": "暂未找到登录二维码图片"}, status=HTTPStatus.NOT_FOUND)
                        return
                    self._send_bytes(
                        qr_file.read_bytes(),
                        "image/png",
                        extra_headers={"Cache-Control": "no-store"},
                    )
                    return

                if not db_path.exists():
                    if path == "/api/meta":
                        self._send_json({"accounts": [], "groups": [], "total_messages": 0})
                        return
                    if path == "/api/messages":
                        self._send_json({"total": 0, "items": []})
                        return

                try:
                    if path == "/api/meta":
                        self._handle_meta()
                    elif path == "/api/messages":
                        self._handle_messages(qs)
                    elif path == "/api/export":
                        self._handle_export(qs)
                    else:
                        self._send_json({"error": "not found"}, status=HTTPStatus.NOT_FOUND)
                except Exception as exc:
                    self._send_json({"error": str(exc)}, status=HTTPStatus.INTERNAL_SERVER_ERROR)

            def _handle_meta(self) -> None:
                with self._open_ro() as conn:
                    total = conn.execute("SELECT COUNT(*) FROM messages").fetchone()[0]
                    accounts = [
                        dict(r)
                        for r in conn.execute(
                            """
                            SELECT self_id, last_online_at, last_offline_at
                            FROM sync_state
                            ORDER BY self_id
                            """
                        ).fetchall()
                    ]
                    if not accounts:
                        accounts = [
                            {"self_id": r["self_id"], "last_online_at": 0, "last_offline_at": 0}
                            for r in conn.execute("SELECT DISTINCT self_id FROM groups ORDER BY self_id").fetchall()
                        ]
                    groups = [
                        dict(r)
                        for r in conn.execute(
                            """
                            SELECT g.self_id, g.group_id, g.group_name,
                                   COUNT(m.id) AS msg_count
                            FROM groups g
                            LEFT JOIN messages m
                                ON g.self_id = m.self_id AND g.group_id = m.group_id
                            GROUP BY g.self_id, g.group_id
                            ORDER BY msg_count DESC, g.group_id ASC
                            """
                        ).fetchall()
                    ]
                    categories = [
                        dict(r)
                        for r in conn.execute(
                            """
                            SELECT category, COUNT(*) AS cnt
                            FROM messages
                            WHERE category != ''
                            GROUP BY category
                            ORDER BY cnt DESC, category ASC
                            """
                        ).fetchall()
                    ]
                self._send_json({
                    "accounts": accounts,
                    "groups": groups,
                    "categories": categories,
                    "total_messages": total,
                })

            def _handle_messages(self, qs: dict[str, list[str]]) -> None:
                limit = min(200, max(1, int((qs.get("limit") or ["50"])[0])))
                offset = max(0, int((qs.get("offset") or ["0"])[0]))
                where_sql, params = _build_where(qs)
                with self._open_ro() as conn:
                    total = conn.execute(
                        f"SELECT COUNT(*) FROM messages m {where_sql}", params
                    ).fetchone()[0]
                    rows = conn.execute(
                        f"""
                        SELECT m.self_id, m.group_id, COALESCE(g.group_name, '') AS group_name,
                               m.message_id, m.user_id, m.sender_name, m.raw_message,
                               m.timestamp, m.is_backfilled, m.category, m.category_reason
                        FROM messages m
                        LEFT JOIN groups g ON m.self_id = g.self_id AND m.group_id = g.group_id
                        {where_sql}
                        ORDER BY m.timestamp DESC, m.id DESC
                        LIMIT ? OFFSET ?
                        """,
                        [*params, limit, offset],
                    ).fetchall()
                self._send_json({"total": total, "items": [dict(r) for r in rows]})

            def _handle_export(self, qs: dict[str, list[str]]) -> None:
                where_sql, params = _build_where(qs)
                buf = io.StringIO()
                writer = csv.writer(buf)
                writer.writerow(["时间", "监控QQ", "群号", "群名", "发送者QQ", "发送者昵称", "来源", "分类", "分类理由", "消息内容"])
                with self._open_ro() as conn:
                    rows = conn.execute(
                        f"""
                        SELECT m.timestamp, m.self_id, m.group_id, COALESCE(g.group_name, '') AS group_name,
                               m.user_id, m.sender_name, m.is_backfilled, m.category, m.category_reason, m.raw_message
                        FROM messages m
                        LEFT JOIN groups g ON m.self_id = g.self_id AND m.group_id = g.group_id
                        {where_sql}
                        ORDER BY m.timestamp DESC, m.id DESC
                        LIMIT 50000
                        """,
                        params,
                    ).fetchall()
                for r in rows:
                    ts_str = time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(r["timestamp"]))
                    writer.writerow([
                        ts_str,
                        r["self_id"],
                        r["group_id"],
                        r["group_name"],
                        r["user_id"],
                        r["sender_name"],
                        "补抓" if r["is_backfilled"] else "实时",
                        r["category"],
                        r["category_reason"],
                        r["raw_message"],
                    ])
                csv_bytes = ("\ufeff" + buf.getvalue()).encode("utf-8")
                self._send_bytes(
                    csv_bytes,
                    "text/csv; charset=utf-8",
                    extra_headers={"Content-Disposition": 'attachment; filename="qq_group_messages.csv"'},
                )

        self._server = ThreadingHTTPServer((self.web_cfg.host, self.web_cfg.port), Handler)
        self._thread = threading.Thread(target=self._server.serve_forever, name="web-viewer", daemon=True)
        self._thread.start()
        self.logger.info("本地网页查看界面已启动: http://%s:%d", self.web_cfg.host, self.web_cfg.port)

    def stop(self) -> None:
        if self._server is not None:
            self._server.shutdown()
            self._server.server_close()
            self._server = None


# ============================================================================
# 8. CLI 与多账号调度入口
# ============================================================================


def setup_logging(level: str) -> None:
    logging.basicConfig(
        level=getattr(logging, level.upper(), logging.INFO),
        format="%(asctime)s | %(levelname)-7s | %(name)-14s | %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )


async def async_main(config: AppConfig, web_only: bool = False) -> None:
    root_logger = logging.getLogger("qq_monitor")
    store = MessageStore(config.db_path)
    proto_manager = ProtocolProcessManager(config.napcat, config.lagrange, root_logger)
    stop_event = asyncio.Event()
    web_viewer: Optional[LocalWebViewer] = None

    if web_only or config.web.enabled:
        web_viewer = LocalWebViewer(
            config.db_path,
            config.web,
            root_logger,
            qr_search_roots=(config.napcat.runtime_dir, config.lagrange.runtime_dir),
        )
        web_viewer.start()

    def _request_stop() -> None:
        if not stop_event.is_set():
            root_logger.info("收到退出信号，正在优雅关闭...")
            stop_event.set()

    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, _request_stop)
        except NotImplementedError:
            signal.signal(sig, lambda *_: _request_stop())

    try:
        llm_worker = LLMClassifierWorker(config.llm, store, stop_event)
        zhihu_monitor = ZhihuMonitor(config.zhihu, store, stop_event)
        github_monitor = GitHubMonitor(config.github, store, stop_event)
        if web_only:
            root_logger.info("当前为纯网页查看模式（--web-only），按 Ctrl+C 退出。")
            await asyncio.gather(stop_event.wait(), llm_worker.run_forever())
        else:
            monitors = [
                AccountMonitor(config, acc, store, proto_manager, stop_event)
                for acc in config.accounts
            ]
            extras = [
                name
                for enabled, name in (
                    (config.zhihu.enabled, "知乎监控"),
                    (config.github.enabled, "GitHub监控"),
                )
                if enabled
            ]
            extra_str = (" + " + " + ".join(extras)) if extras else ""
            root_logger.info("启动多账号监控，共 %d 个 QQ 账号%s。", len(monitors), extra_str)
            await asyncio.gather(
                *(m.run_forever() for m in monitors),
                zhihu_monitor.run_forever(),
                github_monitor.run_forever(),
                llm_worker.run_forever(),
            )
    finally:
        if web_viewer is not None:
            web_viewer.stop()
        proto_manager.terminate_all()
        store.close()
        root_logger.info("已安全关闭网页服务、协议端与数据库连接，程序退出。")


def main() -> None:
    parser = argparse.ArgumentParser(
        description="QQ 群多账号实时监控与断线回溯补抓脚本（单文件、Lagrange.OneBot 自动托管 + 内置网页查看）"
    )
    parser.add_argument(
        "--config",
        type=Path,
        default=DEFAULT_CONFIG_PATH,
        help=f"JSON 配置文件路径（默认: {DEFAULT_CONFIG_PATH}）",
    )
    parser.add_argument(
        "--web-only",
        action="store_true",
        help="仅启动本地网页查看界面，不连接 QQ 协议端",
    )
    args = parser.parse_args()

    if not args.config.exists():
        write_default_config(args.config)
        print(
            f"[初始化] 未找到配置文件，已自动生成模板: {args.config.resolve()}\n"
            "请编辑该文件填入 QQ 号、群过滤规则（及可选的 github_mirror）后，重新运行本脚本。"
        )
        return

    try:
        config = load_config(args.config, require_enabled_accounts=not args.web_only)
    except Exception as exc:
        print(f"[配置错误] 加载 {args.config} 失败: {exc}", file=sys.stderr)
        sys.exit(1)

    setup_logging(config.log_level)
    try:
        asyncio.run(async_main(config, web_only=args.web_only))
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
