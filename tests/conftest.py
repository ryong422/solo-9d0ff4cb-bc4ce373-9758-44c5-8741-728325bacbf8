"""测试公共环境：必须在导入 app 之前完成配置。

两个测试模块共享同一个 SQLite 与节点地址；各自只负责清理数据库文件，
不再分别改写环境变量，避免交叉运行时配置漂移。
"""
from __future__ import annotations

import os
import uuid

TEST_DIR = f"/tmp/platform-test-{uuid.uuid4().hex[:8]}"

os.environ.setdefault("PLATFORM_DB", os.path.join(TEST_DIR, "test.db"))
os.environ.setdefault(
    "PLATFORM_NODES",
    "node-a|模拟节点A|http://testnode-a:9001|8192,"
    "node-b|模拟节点B|http://testnode-b:9002|8192",
)
os.environ.setdefault("NODE_CALL_TIMEOUT", "1.0")
os.environ.setdefault("LOAD_TIMEOUT", "4")
os.environ.setdefault("POLL_INTERVAL", "0.2")
os.environ.setdefault("HEALTH_INTERVAL", "3600")
os.environ.setdefault(
    "PLATFORM_NODE_CREDENTIALS",
    "node-a|initial-cred-a-0001,node-b|initial-cred-b-0002",
)
