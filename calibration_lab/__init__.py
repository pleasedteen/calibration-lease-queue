"""硬件实验室校准队列服务。

包含四个可独立启动的组件：

* ``queue_service.py`` —— 校准队列 HTTP 服务（SQLite 持久化）
* ``worker.py``         —— 校准工作进程
* ``simulator.py``      —— 本地仪器模拟器（仪器上的校准代理）
* ``integration_test.py`` —— 一键本地集成测试驱动
"""

__all__ = ["common"]
