#!/usr/bin/env python3
"""
LinuxCNC ROS2 命令节点
订阅 ROS2 指令 topic，并通过 WebSocket 发送命令到 LinuxCNC。
"""

import rclpy
from rclpy.node import Node
import asyncio, websockets, json, threading, time
from std_msgs.msg import String, Bool, Int32

class LinuxCNCCommandNode(Node):
    def __init__(self):
        super().__init__('linuxcnc_command_node')
        self.declare_parameter('server_uri', 'ws://localhost:8765')
        self.uri = self.get_parameter('server_uri').value

        self.websocket = None

        # ROS2 订阅器，监听指令 topic
        self.create_subscription(String, '/linuxcnc/mdi', self.mdi_cb, 10)
        self.create_subscription(Bool, '/linuxcnc/estop', self.estop_cb, 10)
        self.create_subscription(Bool, '/linuxcnc/power', self.power_cb, 10)
        self.create_subscription(String, '/linuxcnc/mode', self.mode_cb, 10)
        self.create_subscription(Int32, '/linuxcnc/home', self.home_cb, 10)

        # 异步事件循环
        self.loop = asyncio.new_event_loop()
        asyncio.set_event_loop(self.loop)
        self.loop.create_task(self.connect())
        self.thread = threading.Thread(target=self.loop.run_forever, daemon=True)
        self.thread.start()

    async def connect(self):
        """连接到 WebSocket 服务器"""
        try:
            self.websocket = await websockets.connect(f"{self.uri}?type=command")
            self.get_logger().info("✅ 命令节点已连接 WebSocket 服务器")
        except Exception as e:
            self.get_logger().error(f"连接失败: {e}")

    async def send(self, msg):
        """发送消息到 WebSocket"""
        if not self.websocket: return
        try:
            await self.websocket.send(json.dumps(msg))
        except Exception as e:
            self.get_logger().error(f"发送失败: {e}")

    # ------------------- ROS2 callback -------------------

    def mdi_cb(self, msg):
        """MDI G代码命令"""
        asyncio.run_coroutine_threadsafe(
            self.send({"type": "mdi", "command": msg.data}), self.loop
        )

    def estop_cb(self, msg):
        """急停控制"""
        asyncio.run_coroutine_threadsafe(
            self.send({"type": "estop", "action": "on" if msg.data else "off"}), self.loop
        )

    def power_cb(self, msg):
        """机床电源控制"""
        asyncio.run_coroutine_threadsafe(
            self.send({"type": "power", "action": "on" if msg.data else "off"}), self.loop
        )

    def mode_cb(self, msg):
        """运行模式切换"""
        asyncio.run_coroutine_threadsafe(
            self.send({"type": "mode", "mode": msg.data}), self.loop
        )

    def home_cb(self, msg):
        """轴归零"""
        asyncio.run_coroutine_threadsafe(
            self.send({"type": "home", "axis": msg.data}), self.loop
        )

def main(args=None):
    """ROS2 节点入口"""
    rclpy.init(args=args)
    node = LinuxCNCCommandNode()
    try:
        rclpy.spin(node)
    except KeyboardInterrupt:
        pass
    finally:
        node.destroy_node()
        rclpy.shutdown()

if __name__ == '__main__':
    main()
