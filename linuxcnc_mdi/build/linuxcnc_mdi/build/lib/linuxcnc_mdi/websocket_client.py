#!/usr/bin/env python3
import asyncio
import websockets
import json
import time
import rclpy
from rclpy.node import Node
from std_msgs.msg import String
import os

class WebSocketClientNode(Node):
    def __init__(self):
        super().__init__('websocket_client_node')
        
        # 从环境变量获取配置，如果没有则使用默认值
        self.websocket_host = os.getenv('WEBSOCKET_HOST', 'host.docker.internal')
        self.websocket_port = os.getenv('WEBSOCKET_PORT', '8765')
        
        self.uri = f"ws://{self.websocket_host}:{self.websocket_port}"
        self.websocket = None
        
        self.get_logger().info(f"使用WebSocket URI: {self.uri}")
        
        # ROS 2发布器
        self.status_pub = self.create_publisher(String, 'cnc_status', 10)
        
        # 启动WebSocket连接
        self.create_timer(1.0, self.connect_websocket)
        
    async def connect_websocket(self):
        """连接到WebSocket服务器"""
        try:
            if self.websocket is None:
                self.websocket = await websockets.connect(self.uri)
                self.get_logger().info("WebSocket连接成功")
                # 启动消息监听任务
                asyncio.create_task(self.listen_messages())
        except Exception as e:
            self.get_logger().error(f"WebSocket连接失败: {e}")
            self.websocket = None
    
    async def listen_messages(self):
        """监听来自服务器的消息"""
        while self.websocket and not self.websocket.closed:
            try:
                message = await self.websocket.recv()
                status_msg = String()
                status_msg.data = message
                self.status_pub.publish(status_msg)
                self.get_logger().info(f"收到消息: {message}")
            except websockets.exceptions.ConnectionClosed:
                self.get_logger().warn("WebSocket连接已关闭")
                break
            except Exception as e:
                self.get_logger().error(f"接收消息错误: {e}")
                break
        
        # 连接断开后重置
        self.websocket = None
    
    async def send_command(self, command):
        """发送命令到WebSocket服务器"""
        if self.websocket and not self.websocket.closed:
            try:
                await self.websocket.send(json.dumps({
                    'type': 'command',
                    'command': command
                }))
                self.get_logger().info(f"发送命令: {command}")
                return True
            except Exception as e:
                self.get_logger().error(f"发送命令失败: {e}")
                return False
        else:
            self.get_logger().warn("WebSocket未连接，无法发送命令")
            return False

async def command_sequence(node):
    """命令序列示例"""
    await asyncio.sleep(2)  # 等待连接建立
    
    commands = [
        "G21 G90 G94",      # 设置单位、绝对坐标、每分钟进给
        "M3 S1000",         # 启动主轴1000RPM
        "G0 X50 Y50 Z-20",  # 快速移动到位置
        "G0 X0 Y0 Z0",      # 返回原点
        "M5"                # 停止主轴
    ]
    
    for cmd in commands:
        success = await node.send_command(cmd)
        if not success:
            break
        await asyncio.sleep(3)  # 等待命令执行

def main(args=None):
    rclpy.init(args=args)
    node = WebSocketClientNode()
    
    # 创建异步任务运行命令序列
    loop = asyncio.get_event_loop()
    command_task = loop.create_task(command_sequence(node))
    
    try:
        # 运行ROS 2节点
        rclpy.spin(node)
    except KeyboardInterrupt:
        node.get_logger().info("节点被用户中断")
    finally:
        # 清理资源
        if not command_task.done():
            command_task.cancel()
        
        # 关闭WebSocket连接
        if node.websocket and not node.websocket.closed:
            loop.run_until_complete(node.websocket.close())
        
        node.destroy_node()
        rclpy.shutdown()

if __name__ == "__main__":
    main()