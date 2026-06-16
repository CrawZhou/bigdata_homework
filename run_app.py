"""
一键启动脚本：大数据分析看板

功能：
1. 环境自检：检测依赖文件和端口占用
2. 异步启动 uvicorn 后端服务
3. 轮询等待服务就绪
4. 自动打开浏览器
5. 优雅终止（Ctrl+C）
"""

import os
import sys
import socket
import subprocess
import time
import webbrowser
import signal
from pathlib import Path

# ============ 配置 ============
PROJECT_ROOT = Path(r"D:\VScode python\bigdata")
DASHBOARD_DIR = PROJECT_ROOT / "dashboard"
SERVER_FILE = DASHBOARD_DIR / "server.py"
FRONTEND_FILE = DASHBOARD_DIR / "frontend" / "index.html"
HOST = "0.0.0.0"
PORT = 8000
HEALTH_URL = f"http://localhost:{PORT}/api/health"
STARTUP_TIMEOUT = 30  # 秒
POLL_INTERVAL = 0.5   # 秒

# ============ 颜色输出 ============
class Colors:
    RED = "\033[91m"
    GREEN = "\033[92m"
    YELLOW = "\033[93m"
    BLUE = "\033[94m"
    RESET = "\033[0m"

def print_info(msg):
    print(f"{Colors.BLUE}[INFO]{Colors.RESET} {msg}")

def print_success(msg):
    print(f"{Colors.GREEN}[SUCCESS]{Colors.RESET} {msg}")

def print_warning(msg):
    print(f"{Colors.YELLOW}[WARNING]{Colors.RESET} {msg}")

def print_error(msg):
    print(f"{Colors.RED}[ERROR]{Colors.RESET} {msg}")

# ============ 环境自检 ============
def check_environment():
    """检查运行环境，返回 True 表示通过，False 表示失败"""
    print_info("开始环境自检...")

    errors = []

    # 1. 检测 server.py
    if not SERVER_FILE.exists():
        errors.append(f"server.py 不存在: {SERVER_FILE}")
    else:
        print_success(f"server.py 存在")

    # 2. 检测 frontend/index.html
    if not FRONTEND_FILE.exists():
        errors.append(f"index.html 不存在: {FRONTEND_FILE}")
    else:
        print_success(f"index.html 存在")

    # 3. 检测端口占用
    if is_port_in_use(PORT):
        errors.append(f"端口 {PORT} 已被占用，请先关闭相关进程")
    else:
        print_success(f"端口 {PORT} 可用")

    if errors:
        print_error("环境自检未通过：")
        for err in errors:
            print(f"  - {err}")
        return False

    print_success("环境自检通过")
    return True


def is_port_in_use(port):
    """检测端口是否被占用"""
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        try:
            s.bind(("127.0.0.1", port))
            return False
        except OSError:
            return True


# ============ 服务启动 ============
def wait_for_service(process, timeout=STARTUP_TIMEOUT):
    """轮询等待服务就绪，返回 True 表示成功，False 表示超时"""
    print_info(f"等待服务启动（超时 {timeout}s）...")

    elapsed = 0.0
    while elapsed < timeout:
        try:
            # 尝试连接端口
            with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
                s.settimeout(1)
                result = s.connect_ex(("127.0.0.1", PORT))
                if result == 0:
                    # 端口已开放，发送 HTTP 请求检查健康状态
                    import urllib.request
                    try:
                        response = urllib.request.urlopen(HEALTH_URL, timeout=2)
                        if response.status == 200:
                            print_success("服务已就绪")
                            return True
                    except Exception:
                        pass
        except Exception:
            pass

        time.sleep(POLL_INTERVAL)
        elapsed += POLL_INTERVAL
        dots = "." * int(elapsed / POLL_INTERVAL % 5)
        print_info(f"等待中{dots} ({elapsed:.1f}s)")

    print_error("服务启动超时")
    return False


def start_server():
    """启动 uvicorn 服务，返回进程对象"""
    print_info("启动 FastAPI 服务...")

    process = subprocess.Popen(
        [
            sys.executable, "-m", "uvicorn",
            "server:app",
            "--host", HOST,
            "--port", str(PORT),
        ],
        cwd=str(DASHBOARD_DIR),
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        bufsize=1,  # 行缓冲
    )

    print_info(f"子进程 PID: {process.pid}")
    return process


# ============ 主流程 ============
def main():
    print()
    print("=" * 50)
    print("  大数据分析看板 · 一键启动")
    print("=" * 50)
    print()

    # 1. 环境自检
    if not check_environment():
        sys.exit(1)

    print()

    # 2. 启动服务
    process = start_server()

    # 3. 等待就绪
    if not wait_for_service(process):
        print_error("服务启动失败，正在清理...")
        process.terminate()
        process.wait(timeout=5)
        sys.exit(1)

    print()

    # 4. 打开浏览器
    print_info("正在打开浏览器...")
    webbrowser.open(f"http://localhost:{PORT}")
    print_success(f"浏览器已打开: http://localhost:{PORT}")

    print()
    print_success("=" * 50)
    print_success("  服务运行中，按 Ctrl+C 优雅停止")
    print_success("=" * 50)
    print()

    # 5. 监控服务输出（可选：实时打印日志）
    def cleanup():
        """优雅终止子进程"""
        print()
        print_warning("收到停止信号，正在关闭服务...")

        # 终止子进程
        process.terminate()
        try:
            process.wait(timeout=5)
            print_success("服务已关闭")
        except subprocess.TimeoutExpired:
            print_error("服务未响应，强制终止")
            process.kill()
            process.wait()
            print_success("服务已强制关闭")

    # 注册信号处理
    signal.signal(signal.SIGINT, lambda sig, frame: cleanup())
    signal.signal(signal.SIGTERM, lambda sig, frame: cleanup())

    # 实时打印服务输出直到进程结束
    try:
        for line in process.stdout:
            print(line, end="")
    except KeyboardInterrupt:
        cleanup()


if __name__ == "__main__":
    main()