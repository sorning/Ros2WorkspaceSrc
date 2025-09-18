#!/usr/bin/env python3
"""
LinuxCNC ROS2 状态节点
订阅 LinuxCNC WebSocket 服务器的状态消息，并发布到 ROS2 topic。
"""

import rclpy
from rclpy.node import Node
import asyncio, websockets, json, threading, time
from std_msgs.msg import String
from geometry_msgs.msg import PoseStamped

class LinuxCNCStatusNode(Node):
    def __init__(self):
        super().__init__('linuxcnc_status_node')
        # ROS2 参数：WebSocket 服务器地址
        self.declare_parameter('server_uri', 'ws://localhost:8765')
        self.uri = self.get_parameter('server_uri').value

        self.websocket = None
        self.connected = False

        # ROS2 发布器
        # /linuxcnc/status: 发布原始 JSON
        self.status_pub = self.create_publisher(String, '/linuxcnc/status', 10)
        # /linuxcnc/position: 发布 CNC 位置信息
        self.pos_pub = self.create_publisher(PoseStamped, '/linuxcnc/position', 10)

        # 异步事件循环
        self.loop = asyncio.new_event_loop()
        asyncio.set_event_loop(self.loop)
        self.loop.create_task(self.connect())

        # 在单独线程运行事件循环
        self.thread = threading.Thread(target=self.loop.run_forever, daemon=True)
        self.thread.start()

    async def connect(self):
        """连接到 WebSocket 服务器并订阅状态"""
        try:
            self.websocket = await websockets.connect(f"{self.uri}?type=monitor")
            self.connected = True
            self.get_logger().info("✅ 状态节点已连接 WebSocket 服务器")

            # 订阅 status 主题
            await self.websocket.send(json.dumps({
                "type": "subscribe",
                "topics": ["status"]
            }))

            # 启动消息监听
            self.loop.create_task(self.listen())
        except Exception as e:
            self.get_logger().error(f"连接失败: {e}")

    async def listen(self):
        """监听 WebSocket 消息"""
        async for msg in self.websocket:
            try:
                data = json.loads(msg)
                if data.get("type") == "status":
                    self.publish_status(data)
            except Exception as e:
                self.get_logger().error(f"解析消息失败: {e}")

    def publish_status(self, data):
        """发布状态到 ROS2 topic"""
        # 发布原始 JSON
        msg = String()
        msg.data = json.dumps(data)
        self.status_pub.publish(msg)

        # 发布位置 (X,Y,Z)
        pos = data.get("position", [])
        if len(pos) >= 3:
            pose = PoseStamped()
            pose.header.stamp = self.get_clock().now().to_msg()
            pose.header.frame_id = "linuxcnc_base"
            pose.pose.position.x = float(pos[0])
            pose.pose.position.y = float(pos[1])
            pose.pose.position.z = float(pos[2])
            self.pos_pub.publish(pose)

def main(args=None):
    """ROS2 节点入口"""
    rclpy.init(args=args)
    node = LinuxCNCStatusNode()
    try:
        rclpy.spin(node)
    except KeyboardInterrupt:
        pass
    finally:
        node.destroy_node()
        rclpy.shutdown()

if __name__ == '__main__':
    main()
