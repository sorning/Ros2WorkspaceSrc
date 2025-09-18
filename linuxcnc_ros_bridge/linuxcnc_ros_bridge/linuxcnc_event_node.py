#!/usr/bin/env python3
"""
LinuxCNC ROS2 事件节点
接收 LinuxCNC 的 heartbeat 和 error，通过 ROS2 topic 发布。
"""

import rclpy
from rclpy.node import Node
import asyncio, websockets, json, threading
from std_msgs.msg import String, Bool

class LinuxCNCEventNode(Node):
    def __init__(self):
        super().__init__('linuxcnc_event_node')
        self.declare_parameter('server_uri', 'ws://localhost:8765')
        self.uri = self.get_parameter('server_uri').value

        self.websocket = None

        # ROS2 发布器
        self.error_pub = self.create_publisher(String, '/linuxcnc/errors', 10)
        self.heartbeat_pub = self.create_publisher(Bool, '/linuxcnc/heartbeat', 10)

        # 异步事件循环
        self.loop = asyncio.new_event_loop()
        asyncio.set_event_loop(self.loop)
        self.loop.create_task(self.connect())
        self.thread = threading.Thread(target=self.loop.run_forever, daemon=True)
        self.thread.start()

    async def connect(self):
        """连接 WebSocket 服务器并监听事件"""
        try:
            self.websocket = await websockets.connect(f"{self.uri}?type=event")
            self.get_logger().info("✅ 事件节点已连接 WebSocket 服务器")
            self.loop.create_task(self.listen())
        except Exception as e:
            self.get_logger().error(f"连接失败: {e}")

    async def listen(self):
        """监听服务器事件"""
        async for msg in self.websocket:
            try:
                data = json.loads(msg)
                if data.get("type") == "error":
                    err = String()
                    err.data = data.get("message", "")
                    self.error_pub.publish(err)
                elif data.get("type") == "heartbeat":
                    hb = Bool()
                    hb.data = True
                    self.heartbeat_pub.publish(hb)
            except Exception as e:
                self.get_logger().error(f"事件处理失败: {e}")

def main(args=None):
    """ROS2 节点入口"""
    rclpy.init(args=args)
    node = LinuxCNCEventNode()
    try:
        rclpy.spin(node)
    except KeyboardInterrupt:
        pass
    finally:
        node.destroy_node()
        rclpy.shutdown()

if __name__ == '__main__':
    main()
