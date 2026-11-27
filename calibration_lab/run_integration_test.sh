#!/usr/bin/env bash
# 一条命令跑本地集成测试（自带数据，80 秒预算内完成）。
# 仅依赖 Python 3.9+ 标准库，无需安装任何第三方包。
set -euo pipefail
cd "$(dirname "$0")"
exec python3 -I integration_test.py "$@"
