"""WSL/Linux 开发环境统一入口。只管理本次创建的进程。"""
import argparse
import os
from pathlib import Path
import shutil
import signal
import socket
import subprocess
import sys
import time

import httpx
from redis import Redis
from redis.exceptions import RedisError

from config.api_settings import APISettings, QueueSettings

ROOT = Path(__file__).resolve().parents[1]
FRONTEND = ROOT / "frontend"


def needs_build(frontend):
    entry = frontend / "dist/index.html"
    if not entry.is_file() or not (frontend / "dist/assets").is_dir():
        return True
    stamp = entry.stat().st_mtime_ns
    return any(path.stat().st_mtime_ns > stamp for path in
               [*frontend.glob("*.*"), *frontend.joinpath("src").rglob("*")] if path.is_file())


def prepare_frontend(force):
    if not force and not needs_build(FRONTEND):
        return
    env = os.environ.copy()
    # 非交互 WSL 经常只找到 Windows 的 npm。优先使用 WSL 中的 Node。
    npm = shutil.which("npm")
    if not npm or npm.startswith("/mnt/"):
        for folder in sorted((Path.home() / ".nvm/versions/node").glob("*/bin"), reverse=True):
            if (folder / "npm").is_file():
                env["PATH"] = str(folder) + os.pathsep + env["PATH"]
                npm = str(folder / "npm")
                break
    if not npm or npm.startswith("/mnt/"):
        raise SystemExit("前端需要构建，请先在 WSL 安装 Node.js 24 和 npm。")
    modules = FRONTEND / "node_modules"
    lock = modules / ".package-lock.json"
    if not lock.exists() or (FRONTEND / "package-lock.json").stat().st_mtime_ns > lock.stat().st_mtime_ns:
        subprocess.run([npm, "ci"], cwd=FRONTEND, env=env, check=True)
    subprocess.run([npm, "run", "build"], cwd=FRONTEND, env=env, check=True)


def check_redis():
    try:
        with Redis.from_url(QueueSettings().redis_url.get_secret_value(),
                            socket_connect_timeout=2, socket_timeout=2) as client:
            client.ping()
    except RedisError:
        raise SystemExit("无法连接 Redis，请检查服务和 REDIS_URL。") from None


def check_children(children):
    for name, child in children.items():
        if child.poll() is not None:
            raise SystemExit(f"{name} 已退出（{child.returncode}），停止本次启动的服务。")


def stop_children(children):
    # Celery 主进程负责温和停止子进程，避免重复向正在处理任务的进程发信号。
    for child in reversed(list(children.values())):
        if child.poll() is None:
            child.terminate()
    deadline = time.monotonic() + 30
    for child in children.values():
        try:
            child.wait(timeout=max(0, deadline - time.monotonic()))
        except subprocess.TimeoutExpired:
            print("等待退出超时，结束本次启动的进程组。", flush=True)
            try:
                os.killpg(child.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            child.wait()


def wait_api(url, children):
    # API 启动时执行 Alembic 迁移。就绪后再启动任务进程。
    deadline = time.monotonic() + 90
    with httpx.Client(timeout=1, trust_env=False) as client:
        while time.monotonic() < deadline:
            check_children(children)
            try:
                if client.get(url + "/health/ready").status_code == 200:
                    return
            except httpx.HTTPError:
                pass
            time.sleep(.25)
    raise SystemExit("API 启动超时，请检查 PostgreSQL 与迁移日志。")


def start_local_worker(launch, url):
    """启动本机 Worker；没有 OpenCLI 时仍可执行 RSS/NewsNow 与 URL 读取。"""
    from src.local_worker import find_cli

    if find_cli():
        print("检测到本机 OpenCLI，正在读取只读能力目录。", flush=True)
    else:
        print("未找到 OpenCLI，仍启动 Local Worker 执行普通网页和 RSS 采集。", flush=True)
    launch("Local Worker", "src.local_worker", url)


class LocalWorkerSupervisor:
    """Restart a crashed child without stopping API or task workers."""
    def __init__(self, url):
        from src.local_worker import credential_path
        from src.service.device_diagnostics_service import ConnectionJournal
        self.url = url
        self.journal = ConnectionJournal(credential_path(), url)
        self.started = time.monotonic()
        self.failures = 0
        self.restart_at = None

    def check(self, children, launch):
        from src.local_worker import record_connection_failure
        stamp = time.monotonic()
        local = children.get("Local Worker")
        if local is not None and local.poll() is not None:
            del children["Local Worker"]
            if local.returncode == 0:
                self.restart_at = None
                return
            if stamp - self.started >= 60:
                self.failures = 0
            self.failures += 1
            delay = min(60, 2 ** min(self.failures - 1, 6))
            self.restart_at = stamp + delay
            record_connection_failure(self.journal, "worker_crashed", exit_code=local.returncode)
            print(f"Local Worker 异常退出，{delay} 秒后重启。", flush=True)
        if self.restart_at is not None and stamp >= self.restart_at:
            try:
                launch("Local Worker", "src.local_worker", self.url)
            except OSError:
                record_connection_failure(self.journal, "worker_crashed")
                self.restart_at = stamp + 60
            else:
                self.started = stamp
                self.restart_at = None


def main():
    parser = argparse.ArgumentParser(description="启动 InterestRead 本机工作台、API、Celery 和任务投递器")
    device = parser.add_mutually_exclusive_group()
    device.add_argument("--no-opencli", action="store_true", help="跳过自动检测和本机采集")
    device.add_argument("--opencli", action="store_true", help=argparse.SUPPRESS)
    parser.add_argument("--build", action="store_true", help="强制重新构建前端")
    parser.add_argument("--port", type=int, default=8000, help="本机 HTTP 端口，默认 8000")
    args = parser.parse_args()
    if not 1 <= args.port <= 65535:
        parser.error("端口须在 1～65535 之间")
    if APISettings().public_mode:
        parser.error("公网模式需要 HTTPS，请使用独立部署流程。")
    url = f"http://127.0.0.1:{args.port}"
    children = {}

    def launch(name, *command, **kwargs):
        children[name] = subprocess.Popen([sys.executable, "-u", "-m", *command],
                                          cwd=ROOT, start_new_session=True, **kwargs)
        return children[name]

    def interrupt(*_):
        raise KeyboardInterrupt

    signal.signal(signal.SIGTERM, interrupt)
    try:
        with socket.socket() as listener:
            listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            try:
                listener.bind(("127.0.0.1", args.port))
                listener.listen()
            except OSError:
                raise SystemExit(f"无法监听 {url}，请检查端口是否已占用。") from None
            check_redis()
            local = ROOT / ".state/mysql-local"
            if (local/"url").exists() and not os.getenv("NEWS_MYSQL_URL"):
                with socket.socket(socket.AF_UNIX) as probe:
                    if probe.connect_ex(str(local/"mysql.sock")):
                        subprocess.run(["bash",str(local/"start.sh"),"--daemonize"],check=True)
            prepare_frontend(args.build)
            fd = listener.fileno()
            launch("API", "uvicorn", "src.main:app", "--no-proxy-headers", "--fd", str(fd),
                   pass_fds=(fd,), env=dict(os.environ, IR_LOOPBACK_TEST_PORT=str(args.port)))
            wait_api(url, children)
        launch("Celery", "celery", "-A", "src.worker:celery_app", "worker", "--loglevel=INFO")
        launch("任务投递器", "src.worker")
        print(f"工作台 {url}/  |  按 Ctrl+C 停止本次启动的服务", flush=True)
        supervisor = None
        if not args.no_opencli:
            start_local_worker(launch, url)
            supervisor = LocalWorkerSupervisor(url)
        while True:
            if supervisor is not None:
                supervisor.check(children, launch)
            check_children(children)
            time.sleep(.5)
    except KeyboardInterrupt:
        print("正在停止 InterestRead…", flush=True)
    finally:
        signal.signal(signal.SIGTERM, signal.SIG_IGN)
        signal.signal(signal.SIGINT, signal.SIG_IGN)
        stop_children(children)


if __name__ == "__main__":
    main()
