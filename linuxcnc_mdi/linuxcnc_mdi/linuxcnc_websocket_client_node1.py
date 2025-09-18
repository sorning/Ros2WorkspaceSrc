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
        self.status_publisher = self.create_publisher(String, '/linuxcnc/status', 10)
        self.position_publisher = self.create_publisher(PoseStamped, '/linuxcnc/position', 10)
        self.error_publisher = self.create_publisher(String, '/linuxcnc/errors', 10)
        
        # ROS2 订阅器
        self.command_subscriber = self.create_subscription(
            String,
            '/linuxcnc/command',
            self.command_callback,
            10
        )
        
        # 服务（可选）
        # self.execute_service = self.create_service(ExecuteMDI, '/linuxcnc/execute_mdi', self.execute_mdi_callback)
        
        # 参数
        self.declare_parameter('websocket_uri', 'ws://localhost:8765')
        self.declare_parameter('update_rate', 10.0)  # Hz
        
        # 启动WebSocket连接
        self.ws_thread = Thread(target=self.run_websocket_client)
        self.ws_thread.daemon = True
        self.ws_thread.start()
        
        self.get_logger().info("LinuxCNC MDI WebSocket客户端已启动")

    def command_callback(self, msg):
        """处理ROS2命令消息"""
        command = msg.data.strip()
        if command:
            self.get_logger().info(f"收到MDI命令: {command}")
            # 使用线程安全的异步调用
            future = asyncio.run_coroutine_threadsafe(
                self.send_command(command),
                self.loop
            )
            try:
                result = future.result(timeout=5.0)
                if result:
                    self.get_logger().info(f"命令执行成功: {command}")
                else:
                    self.get_logger().error(f"命令执行失败: {command}")
            except Exception as e:
                self.get_logger().error(f"发送命令超时: {e}")

    async def connect(self):
        """连接到WebSocket服务器"""
        uri = self.get_parameter('websocket_uri').value
        try:
            self.websocket = await websockets.connect(uri, ping_interval=20, ping_timeout=40)
            self.connected = True
            self.get_logger().info(f"成功连接到服务器 {uri}")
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
        """发送MDI命令到LinuxCNC"""
        if not self.connected:
            self.get_logger().warn("未连接到服务器")
            return False
            
        try:
            message = {
                'type': 'command',
                'command': command,
                'id': f"cmd_{int(time.time() * 1000)}"
            }
            await self.websocket.send(json.dumps(message))
            
            # 等待响应
            response = await self.websocket.recv()
            result = json.loads(response)
            
            if result.get('status') == 'success':
                return True
            else:
                error_msg = result.get('message', '未知错误')
                self.get_logger().error(f"命令执行失败: {error_msg}")
                
                # 发布错误信息
                error_msg_obj = String()
                error_msg_obj.data = f"{command}: {error_msg}"
                self.error_publisher.publish(error_msg_obj)
                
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
                'id': f"status_{int(time.time() * 1000)}"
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
        update_rate = self.get_parameter('update_rate').value
        update_interval = 1.0 / update_rate
        
        while self.connected and not self.loop.is_closed():
            try:
                await self.get_status()
                await asyncio.sleep(update_interval)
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
                while self.connected and not self.loop.is_closed():
                    await asyncio.sleep(1)
                    
                if monitor_task:
                    monitor_task.cancel()
                    try:
                        await monitor_task
                    except asyncio.CancelledError:
                        pass
                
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
            self.get_logger().info("WebSocket客户端被用户中断")
        except Exception as e:
            self.get_logger().error(f"WebSocket客户端运行失败: {e}")
        finally:
            if not self.loop.is_closed():
                self.loop.close()

    def destroy_node(self):
        """销毁节点时的清理工作"""
        self.get_logger().info("正在关闭WebSocket客户端...")
        if hasattr(self, 'loop') and not self.loop.is_closed():
            # 创建任务来关闭循环
            async def close_loop():
                self.connected = False
                await self.disconnect()
                self.loop.stop()
            
            asyncio.run_coroutine_threadsafe(close_loop(), self.loop)
        
        super().destroy_node()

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