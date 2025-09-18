# # #!/usr/bin/env python3
# # import asyncio
# # import websockets
# # import json
# # import rclpy
# # from rclpy.node import Node
# # from std_msgs.msg import String
# # import os
# # import sys

# # # ==============================
# # # Python 3.12 事件循环兼容处理
# # # ==============================
# # if sys.version_info >= (3, 12):
# #     # Windows 平台使用 WindowsSelectorEventLoopPolicy，否则默认策略
# #     asyncio.set_event_loop_policy(
# #         asyncio.WindowsSelectorEventLoopPolicy() if os.name == 'nt' else asyncio.DefaultEventLoopPolicy()
# #     )

# # def get_event_loop():
# #     """获取当前事件循环，如果没有就新建一个"""
# #     try:
# #         return asyncio.get_running_loop()
# #     except RuntimeError:
# #         loop = asyncio.new_event_loop()
# #         asyncio.set_event_loop(loop)
# #         return loop

# # # ==============================
# # # ROS2 WebSocket 客户端节点
# # # ==============================
# # class WebSocketClientNode(Node):
# #     def __init__(self):
# #         super().__init__('websocket_client_node')
        
# #         # 从环境变量获取配置，如果没有则使用默认值
# #         self.websocket_host = os.getenv('WEBSOCKET_HOST', 'localhost')
# #         self.websocket_port = os.getenv('WEBSOCKET_PORT', '8765')
# #         self.uri = f"ws://{self.websocket_host}:{self.websocket_port}"
# #         self.websocket = None
        
# #         self.get_logger().info(f"使用WebSocket URI: {self.uri}")
        
# #         # ROS 2 发布器
# #         self.status_pub = self.create_publisher(String, 'cnc_status', 10)
        
# #         # 获取 Python 3.12 兼容事件循环
# #         self.loop = get_event_loop()
        
# #         # 定时器用于尝试连接 WebSocket
# #         self.create_timer(1.0, self.try_connect_websocket)
    
# #     # ========================================
# #     # 定时器回调：尝试异步连接 WebSocket
# #     # ========================================
# #     def try_connect_websocket(self):
# #         if self.websocket is None or self.websocket.closed:
# #             # 调用协程进行连接
# #             asyncio.ensure_future(self.connect_websocket(), loop=self.loop)

# #     # ==============================
# #     # 异步连接 WebSocket
# #     # ==============================
# #     async def connect_websocket(self):
# #         try:
# #             self.websocket = await websockets.connect(self.uri)
# #             self.get_logger().info("WebSocket连接成功")
# #             # 启动监听消息协程
# #             asyncio.create_task(self.listen_messages(), name="ws_listen_task")
# #         except Exception as e:
# #             self.get_logger().error(f"WebSocket连接失败: {e}")
# #             self.websocket = None
    
# #     # ==============================
# #     # 异步监听 WebSocket 消息
# #     # ==============================
# #     async def listen_messages(self):
# #         while self.websocket and not self.websocket.closed:
# #             try:
# #                 message = await self.websocket.recv()
# #                 msg = String()
# #                 msg.data = message
# #                 self.status_pub.publish(msg)
# #                 self.get_logger().info(f"收到消息: {message}")
# #             except websockets.exceptions.ConnectionClosed:
# #                 self.get_logger().warn("WebSocket连接已关闭")
# #                 break
# #             except Exception as e:
# #                 self.get_logger().error(f"接收消息错误: {e}")
# #                 break
# #         # 连接断开后重置
# #         self.websocket = None

# #     # ==============================
# #     # 发送命令到 WebSocket
# #     # ==============================
# #     async def send_command(self, command):
# #         if self.websocket and not self.websocket.closed:
# #             try:
# #                 await self.websocket.send(json.dumps({'type':'command','command':command}))
# #                 self.get_logger().info(f"发送命令: {command}")
# #                 return True
# #             except Exception as e:
# #                 self.get_logger().error(f"发送命令失败: {e}")
# #                 return False
# #         else:
# #             self.get_logger().warn("WebSocket未连接，无法发送命令")
# #             return False

# # # ==============================
# # # 示例命令序列
# # # ==============================
# # async def command_sequence(node: WebSocketClientNode):
# #     await asyncio.sleep(2)  # 等待连接建立
# #     commands = [
# #         "G21 G90 G94",      # 设置单位、绝对坐标、每分钟进给
# #         "M3 S1000",         # 启动主轴1000RPM
# #         "G0 X50 Y50 Z-20",  # 快速移动到位置
# #         "G0 X0 Y0 Z0",      # 返回原点
# #         "M5"                # 停止主轴
# #     ]
# #     for cmd in commands:
# #         success = await node.send_command(cmd)
# #         if not success:
# #             break
# #         await asyncio.sleep(3)  # 等待命令执行

# # # ==============================
# # # 主函数
# # # ==============================
# # def main(args=None):
# #     rclpy.init(args=args)
# #     node = WebSocketClientNode()
    
# #     # 创建异步任务运行命令序列
# #     loop = node.loop
# #     command_task = asyncio.ensure_future(command_sequence(node), loop=loop)
    
# #     try:
# #         # 运行 ROS2 节点
# #         rclpy.spin(node)
# #     except KeyboardInterrupt:
# #         node.get_logger().info("节点被用户中断")
# #     finally:
# #         # 清理任务
# #         if not command_task.done():
# #             command_task.cancel()
# #         # 关闭 WebSocket
# #         if node.websocket and not node.websocket.closed:
# #             loop.run_until_complete(node.websocket.close())
# #         node.destroy_node()
# #         rclpy.shutdown()

# # if __name__ == "__main__":
# #     main()





# #!/usr/bin/env python3
# import asyncio
# import websockets
# import json
# import rclpy
# from rclpy.node import Node
# from std_msgs.msg import String
# import os

# class WebSocketClientNode(Node):
#     def __init__(self):
#         super().__init__('websocket_client_node')

#         # 获取 WebSocket 配置
#         self.websocket_host = os.getenv('WEBSOCKET_HOST', '0.0.0.0')
#         self.websocket_port = os.getenv('WEBSOCKET_PORT', '8765')
#         self.uri = f"ws://{self.websocket_host}:{self.websocket_port}"
#         self.websocket = None

#         self.get_logger().info(f"使用 WebSocket URI: {self.uri}")

#         # ROS 2 发布器，用于 CNC 状态
#         self.status_pub = self.create_publisher(String, 'cnc_status', 10)

#     async def websocket_loop(self):
#         """自动重连 WebSocket 循环"""
#         while rclpy.ok():
#             try:
#                 self.websocket = await websockets.connect(self.uri)
#                 self.get_logger().info("WebSocket 连接成功")
#                 await self.listen_messages()
#             except Exception as e:
#                 self.get_logger().error(f"WebSocket 连接失败: {e}")
#                 await asyncio.sleep(2)  # 重连间隔
#             finally:
#                 self.websocket = None

#     async def listen_messages(self):
#         """监听来自 WebSocket 的消息"""
#         try:
#             async for message in self.websocket:
#                 msg = String()
#                 msg.data = message
#                 self.status_pub.publish(msg)
#                 self.get_logger().info(f"收到消息: {message}")
#         except websockets.exceptions.ConnectionClosed:
#             self.get_logger().warn("WebSocket 连接已关闭")
#         except Exception as e:
#             self.get_logger().error(f"接收消息错误: {e}")

#     async def send_command(self, command: str) -> bool:
#         """发送命令到 WebSocket"""
#         if self.websocket and not self.websocket.closed:
#             try:
#                 await self.websocket.send(json.dumps({'type': 'command', 'command': command}))
#                 self.get_logger().info(f"发送命令: {command}")
#                 return True
#             except Exception as e:
#                 self.get_logger().error(f"发送命令失败: {e}")
#                 return False
#         else:
#             self.get_logger().warn("WebSocket 未连接，无法发送命令")
#             return False

# async def command_sequence(node: WebSocketClientNode):
#     """示例命令序列"""
#     await asyncio.sleep(2)  # 等待 WebSocket 连接建立

#     commands = [
#         "G21 G90 G94",      # 设置单位、绝对坐标、每分钟进给
#         "M3 S1000",         # 启动主轴 1000 RPM
#         "G0 X50 Y50 Z-20",  # 快速移动到位置
#         "G0 X0 Y0 Z0",      # 返回原点
#         "M5"                # 停止主轴
#     ]

#     for cmd in commands:
#         success = await node.send_command(cmd)
#         if not success:
#             break
#         await asyncio.sleep(3)  # 等待命令执行

# async def main_async():
#     """ROS2 + asyncio 主函数"""
#     rclpy.init()
#     node = WebSocketClientNode()

#     # 获取当前事件循环
#     loop = asyncio.get_running_loop()
#     # 创建 WebSocket 循环和命令序列任务
#     loop.create_task(node.websocket_loop())
#     loop.create_task(command_sequence(node))

#     try:
#         # 运行 ROS2 节点
#         rclpy.spin(node)
#     except KeyboardInterrupt:
#         node.get_logger().info("节点被用户中断")
#     finally:
#         # 关闭 WebSocket
#         if node.websocket and not node.websocket.closed:
#             await node.websocket.close()
#         node.destroy_node()
#         rclpy.shutdown()

# if __name__ == "__main__":
#     asyncio.run(main_async())







#!/usr/bin/env python3
import rclpy
from rclpy.node import Node
import asyncio
import websockets
import json
import time
from datetime import datetime
from threading import Thread
from std_msgs.msg import String
from geometry_msgs.msg import PoseStamped

class LinuxCNCWebSocketClient(Node):
    def __init__(self):
        super().__init__('linuxcnc_websocket_client')
        self.uri = "ws://localhost:8765"
        self.websocket = None
        self.connected = False
        self.last_status = None
        
        # ROS2 发布器
        self.status_publisher = self.create_publisher(String, 'linuxcnc_status', 10)
        self.position_publisher = self.create_publisher(PoseStamped, 'linuxcnc_position', 10)
        
        # ROS2 订阅器
        self.command_subscriber = self.create_subscription(
            String,
            'linuxcnc_command',
            self.command_callback,
            10
        )
        
        # 启动WebSocket连接
        self.ws_thread = Thread(target=self.run_websocket_client)
        self.ws_thread.daemon = True
        self.ws_thread.start()
        
        self.get_logger().info("LinuxCNC WebSocket客户端已启动")

    def command_callback(self, msg):
        """处理ROS2命令消息"""
        command = msg.data.strip()
        if command:
            asyncio.run_coroutine_threadsafe(
                self.send_command(command),
                self.loop
            )

    async def connect(self):
        """连接到WebSocket服务器"""
        try:
            self.websocket = await websockets.connect(self.uri)
            self.connected = True
            self.get_logger().info(f"成功连接到服务器 {self.uri}")
            return True
        except Exception as e:
            self.get_logger().error(f"连接失败: {e}")
            return False

    async def disconnect(self):
        """断开与服务器的连接"""
        if self.websocket:
            await self.websocket.close()
            self.connected = False
            self.get_logger().info("已断开与服务器的连接")

    async def send_command(self, command):
        """发送命令到LinuxCNC"""
        if not self.connected:
            self.get_logger().warn("未连接到服务器")
            return False
            
        try:
            message = {
                'type': 'command',
                'command': command,
                'id': str(time.time())
            }
            await self.websocket.send(json.dumps(message))
            
            # 等待响应
            response = await self.websocket.recv()
            result = json.loads(response)
            
            if result.get('status') == 'success':
                self.get_logger().info(f"命令执行成功: {command}")
                return True
            else:
                self.get_logger().error(f"命令执行失败: {result.get('message', '未知错误')}")
                return False
                
        except Exception as e:
            self.get_logger().error(f"发送命令时出错: {e}")
            return False

    async def get_status(self):
        """获取LinuxCNC状态"""
        if not self.connected:
            self.get_logger().warn("未连接到服务器")
            return None
            
        try:
            message = {
                'type': 'status',
                'id': str(time.time())
            }
            await self.websocket.send(json.dumps(message))
            
            # 等待响应
            response = await self.websocket.recv()
            self.last_status = json.loads(response)
            
            # 发布到ROS2话题
            self.publish_status(self.last_status)
            
            return self.last_status
            
        except Exception as e:
            self.get_logger().error(f"获取状态时出错: {e}")
            return None

    def publish_status(self, status):
        """将状态发布到ROS2话题"""
        if not status:
            return
            
        # 发布原始状态消息
        status_msg = String()
        status_msg.data = json.dumps(status)
        self.status_publisher.publish(status_msg)
        
        # 发布位置信息
        if 'position' in status and len(status['position']) >= 3:
            pose_msg = PoseStamped()
            pose_msg.header.stamp = self.get_clock().now().to_msg()
            pose_msg.header.frame_id = "linuxcnc_base"
            
            positions = status['position']
            pose_msg.pose.position.x = float(positions[0])
            pose_msg.pose.position.y = float(positions[1])
            pose_msg.pose.position.z = float(positions[2])
            
            self.position_publisher.publish(pose_msg)

    async def status_monitor(self):
        """状态监控循环"""
        while self.connected:
            try:
                await self.get_status()
                await asyncio.sleep(0.1)  # 10Hz更新
            except Exception as e:
                self.get_logger().error(f"状态监控错误: {e}")
                await asyncio.sleep(1)

    async def run_client(self):
        """运行WebSocket客户端"""
        if await self.connect():
            try:
                # 启动状态监控
                monitor_task = asyncio.create_task(self.status_monitor())
                
                # 保持连接
                while self.connected:
                    await asyncio.sleep(1)
                    
                monitor_task.cancel()
                
            except Exception as e:
                self.get_logger().error(f"客户端运行错误: {e}")
            finally:
                await self.disconnect()

    def run_websocket_client(self):
        """在新线程中运行WebSocket客户端"""
        self.loop = asyncio.new_event_loop()
        asyncio.set_event_loop(self.loop)
        
        try:
            self.loop.run_until_complete(self.run_client())
        except KeyboardInterrupt:
            self.get_logger().info("客户端被用户中断")
        except Exception as e:
            self.get_logger().error(f"客户端运行失败: {e}")
        finally:
            self.loop.close()

def main(args=None):
    rclpy.init(args=args)
    
    try:
        client = LinuxCNCWebSocketClient()
        rclpy.spin(client)
    except KeyboardInterrupt:
        client.get_logger().info("ROS2节点被用户中断")
    except Exception as e:
        client.get_logger().error(f"ROS2节点运行失败: {e}")
    finally:
        client.destroy_node()
        rclpy.shutdown()

if __name__ == "__main__":
    main()