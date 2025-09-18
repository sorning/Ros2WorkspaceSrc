#!/usr/bin/env python3
import rclpy
from rclpy.node import Node
import asyncio
import websockets
import json
import time
import threading
from datetime import datetime

class LinuxCNCWebSocketClient(Node):
    def __init__(self):
        super().__init__('linuxcnc_websocket_client')
        self.declare_parameter('server_uri', 'ws://localhost:8765')
        self.declare_parameter('client_type', 'monitor')
        
        self.uri = self.get_parameter('server_uri').value
        self.client_type = self.get_parameter('client_type').value
        self.websocket = None
        self.connected = False
        self.last_status = None
        self.status_callbacks = []
        self.message_callbacks = []
        self.running = False
        
        self.get_logger().info(f"连接到服务器: {self.uri}")
        self.get_logger().info(f"客户端类型: {self.client_type}")
        
        # 设置异步事件循环
        self.loop = asyncio.new_event_loop()
        asyncio.set_event_loop(self.loop)
        
        # 启动连接
        self.loop.create_task(self.connect())
        
        # 在单独线程中运行异步循环
        self.async_thread = threading.Thread(target=self.run_async_loop, daemon=True)
        self.async_thread.start()
    
    def run_async_loop(self):
        """运行异步事件循环"""
        asyncio.set_event_loop(self.loop)
        try:
            self.loop.run_forever()
        finally:
            self.loop.close()
    
    async def connect(self):
        """连接到WebSocket服务器"""
        try:
            connect_uri = f"{self.uri}?type={self.client_type}"
            self.websocket = await websockets.connect(connect_uri)
            self.connected = True
            self.running = True
            self.get_logger().info("✅ 成功连接到服务器")
            
            await self.subscribe(['status'])
            self.loop.create_task(self.listen_for_messages())
            
        except Exception as e:
            self.get_logger().error(f"❌ 连接失败: {e}")
    
    async def disconnect(self):
        """断开与服务器的连接"""
        self.running = False
        if self.websocket:
            await self.websocket.close()
            self.connected = False
            self.get_logger().info("🔌 已断开与服务器的连接")
            
    async def listen_for_messages(self):
        """监听服务器推送的消息"""
        try:
            async for message in self.websocket:
                try:
                    data = json.loads(message)
                    await self.handle_message(data)
                except json.JSONDecodeError:
                    self.get_logger().warn(f"收到无效JSON消息")
                except Exception as e:
                    self.get_logger().error(f"处理消息时出错: {e}")
        except Exception as e:
            self.get_logger().error(f"监听消息时出错: {e}")
            self.connected = False
    
    async def handle_message(self, data):
        """处理接收到的消息"""
        message_type = data.get('type', 'unknown')
        
        for callback in self.message_callbacks:
            await callback(data)
        
        if message_type == 'status':
            self.last_status = data
            for callback in self.status_callbacks:
                await callback(data)
                
        elif message_type == 'heartbeat':
            self.get_logger().info("💓 收到心跳")
            
        elif message_type == 'error':
            self.get_logger().error(f"错误: {data.get('message')}")
    
    def add_status_callback(self, callback):
        """添加状态更新回调"""
        self.status_callbacks.append(callback)
        
    def add_message_callback(self, callback):
        """添加消息回调"""
        self.message_callbacks.append(callback)
        
    async def subscribe(self, topics):
        """订阅主题"""
        if not self.connected:
            self.get_logger().error("❌ 未连接到服务器")
            return False
            
        try:
            message = {
                'type': 'subscribe',
                'topics': topics,
                'id': f'subscribe_{int(time.time()*1000)}'
            }
            await self.websocket.send(json.dumps(message))
            self.get_logger().info(f"📩 已订阅主题: {topics}")
            return True
        except Exception as e:
            self.get_logger().error(f"❌ 订阅失败: {e}")
            return False
            
    async def unsubscribe(self, topics):
        """取消订阅主题"""
        if not self.connected:
            self.get_logger().error("❌ 未连接到服务器")
            return False
            
        try:
            message = {
                'type': 'unsubscribe',
                'topics': topics,
                'id': f'unsubscribe_{int(time.time()*1000)}'
            }
            await self.websocket.send(json.dumps(message))
            self.get_logger().info(f"📩 已取消订阅主题: {topics}")
            return True
        except Exception as e:
            self.get_logger().error(f"❌ 取消订阅失败: {e}")
            return False
            
    async def send_heartbeat(self):
        """发送心跳"""
        if not self.connected:
            return False
            
        try:
            message = {
                'type': 'heartbeat',
                'id': f'heartbeat_{int(time.time()*1000)}'
            }
            await self.websocket.send(json.dumps(message))
            return True
        except Exception as e:
            self.get_logger().error(f"❌ 发送心跳失败: {e}")
            return False
            
    async def send_command(self, command_type, **kwargs):
        """发送命令到服务器"""
        if not self.connected:
            self.get_logger().error("❌ 未连接到服务器")
            return None
            
        try:
            message = {
                'type': command_type,
                'id': f'{command_type}_{int(time.time()*1000)}',
                **kwargs
            }
            await self.websocket.send(json.dumps(message))
            
            # 对于需要响应的命令，等待响应
            if command_type in ['estop', 'power', 'home', 'mode', 'mdi']:
                response = await self.websocket.recv()
                return json.loads(response)
            return {'status': 'success', 'message': '命令已发送'}
                
        except Exception as e:
            self.get_logger().error(f"❌ 发送命令时出错: {e}")
            return {'status': 'error', 'message': str(e)}
            
    async def send_mdi_command(self, command):
        """发送MDI命令"""
        return await self.send_command('mdi', command=command)
        
    async def set_estop(self, action):
        """设置急停状态"""
        return await self.send_command('estop', action=action)
        
    async def set_power(self, action):
        """设置电源状态"""
        return await self.send_command('power', action=action)
        
    async def set_mode(self, mode):
        """设置运行模式"""
        return await self.send_command('mode', mode=mode)
        
    async def home_axis(self, axis=-1):
        """归零轴"""
        return await self.send_command('home', axis=axis)

    async def get_status(self):
        """获取LinuxCNC状态"""
        if not self.connected:
            self.get_logger().error("❌ 未连接到服务器")
            return None
            
        try:
            message = {
                'type': 'status_request'
            }
            await self.websocket.send(json.dumps(message))
            
            # 等待响应
            response = await self.websocket.recv()
            self.last_status = json.loads(response)
            
            return self.last_status
            
        except Exception as e:
            self.get_logger().error(f"❌ 获取状态时出错: {e}")
            return None

    def cleanup(self):
        """清理资源"""
        self.running = False
        if self.loop.is_running():
            self.loop.call_soon_threadsafe(self.loop.stop)

def main(args=None):
    rclpy.init(args=args)
    
    node = LinuxCNCWebSocketClient()
    
    try:
        rclpy.spin(node)
    except KeyboardInterrupt:
        print("\n正在关闭节点...")
    finally:
        # 清理资源
        node.cleanup()
        node.destroy_node()
        try:
            rclpy.shutdown()
        except:
            pass  # 忽略shutdown错误

if __name__ == "__main__":
    main()





# #!/usr/bin/env python3
# import rclpy
# from rclpy.node import Node
# import asyncio
# import websockets
# import json
# import time
# from datetime import datetime
# from threading import Thread
# from std_msgs.msg import String
# from geometry_msgs.msg import PoseStamped

# class LinuxCNCWebSocketClient(Node):
#     def __init__(self):
#         super().__init__('linuxcnc_websocket_client')
#         self.uri = "ws://localhost:8765"
#         self.websocket = None
#         self.connected = False
#         self.last_status = None
        
#         # ROS2 发布器
#         self.status_publisher = self.create_publisher(String, '/linuxcnc/status', 10)
#         self.position_publisher = self.create_publisher(PoseStamped, '/linuxcnc/position', 10)
#         self.error_publisher = self.create_publisher(String, '/linuxcnc/errors', 10)
        
#         # ROS2 订阅器
#         self.command_subscriber = self.create_subscription(
#             String,
#             '/linuxcnc/command',
#             self.command_callback,
#             10
#         )
        
#         # 服务（可选）
#         # self.execute_service = self.create_service(ExecuteMDI, '/linuxcnc/execute_mdi', self.execute_mdi_callback)
        
#         # 参数
#         self.declare_parameter('websocket_uri', 'ws://localhost:8765')
#         self.declare_parameter('update_rate', 10.0)  # Hz
        
#         # 启动WebSocket连接
#         self.ws_thread = Thread(target=self.run_websocket_client)
#         self.ws_thread.daemon = True
#         self.ws_thread.start()
        
#         self.get_logger().info("LinuxCNC MDI WebSocket客户端已启动")

#     def command_callback(self, msg):
#         """处理ROS2命令消息"""
#         command = msg.data.strip()
#         if command:
#             self.get_logger().info(f"收到MDI命令: {command}")
#             # 使用线程安全的异步调用
#             future = asyncio.run_coroutine_threadsafe(
#                 self.send_command(command),
#                 self.loop
#             )
#             try:
#                 result = future.result(timeout=5.0)
#                 if result:
#                     self.get_logger().info(f"命令执行成功: {command}")
#                 else:
#                     self.get_logger().error(f"命令执行失败: {command}")
#             except Exception as e:
#                 self.get_logger().error(f"发送命令超时: {e}")

#     async def connect(self):
#         """连接到WebSocket服务器"""
#         uri = self.get_parameter('websocket_uri').value
#         try:
#             self.websocket = await websockets.connect(uri, ping_interval=20, ping_timeout=40)
#             self.connected = True
#             self.get_logger().info(f"成功连接到服务器 {uri}")
#             return True
#         except Exception as e:
#             self.get_logger().error(f"连接失败: {e}")
#             return False

#     async def disconnect(self):
#         """断开与服务器的连接"""
#         if self.websocket:
#             await self.websocket.close()
#             self.connected = False
#             self.get_logger().info("已断开与服务器的连接")

#     async def send_command(self, command):
#         """发送MDI命令到LinuxCNC"""
#         if not self.connected:
#             self.get_logger().warn("未连接到服务器")
#             return False
            
#         try:
#             message = {
#                 'type': 'command',
#                 'command': command,
#                 'id': f"cmd_{int(time.time() * 1000)}"
#             }
#             await self.websocket.send(json.dumps(message))
            
#             # 等待响应
#             response = await self.websocket.recv()
#             result = json.loads(response)
            
#             if result.get('status') == 'success':
#                 return True
#             else:
#                 error_msg = result.get('message', '未知错误')
#                 self.get_logger().error(f"命令执行失败: {error_msg}")
                
#                 # 发布错误信息
#                 error_msg_obj = String()
#                 error_msg_obj.data = f"{command}: {error_msg}"
#                 self.error_publisher.publish(error_msg_obj)
                
#                 return False
                
#         except Exception as e:
#             self.get_logger().error(f"发送命令时出错: {e}")
#             return False

#     async def get_status(self):
#         """获取LinuxCNC状态"""
#         if not self.connected:
#             self.get_logger().warn("未连接到服务器")
#             return None
            
#         try:
#             message = {
#                 'type': 'status',
#                 'id': f"status_{int(time.time() * 1000)}"
#             }
#             await self.websocket.send(json.dumps(message))
            
#             # 等待响应
#             response = await self.websocket.recv()
#             self.last_status = json.loads(response)
            
#             # 发布到ROS2话题
#             self.publish_status(self.last_status)
            
#             return self.last_status
            
#         except Exception as e:
#             self.get_logger().error(f"获取状态时出错: {e}")
#             return None

#     def publish_status(self, status):
#         """将状态发布到ROS2话题"""
#         if not status:
#             return
            
#         # 发布原始状态消息
#         status_msg = String()
#         status_msg.data = json.dumps(status)
#         self.status_publisher.publish(status_msg)
        
#         # 发布位置信息
#         if 'position' in status and len(status['position']) >= 3:
#             pose_msg = PoseStamped()
#             pose_msg.header.stamp = self.get_clock().now().to_msg()
#             pose_msg.header.frame_id = "linuxcnc_base"
            
#             positions = status['position']
#             pose_msg.pose.position.x = float(positions[0])
#             pose_msg.pose.position.y = float(positions[1])
#             pose_msg.pose.position.z = float(positions[2])
            
#             self.position_publisher.publish(pose_msg)

#     async def status_monitor(self):
#         """状态监控循环"""
#         update_rate = self.get_parameter('update_rate').value
#         update_interval = 1.0 / update_rate
        
#         while self.connected and not self.loop.is_closed():
#             try:
#                 await self.get_status()
#                 await asyncio.sleep(update_interval)
#             except Exception as e:
#                 self.get_logger().error(f"状态监控错误: {e}")
#                 await asyncio.sleep(1)

#     async def run_client(self):
#         """运行WebSocket客户端"""
#         if await self.connect():
#             try:
#                 # 启动状态监控
#                 monitor_task = asyncio.create_task(self.status_monitor())
                
#                 # 保持连接
#                 while self.connected and not self.loop.is_closed():
#                     await asyncio.sleep(1)
                    
#                 if monitor_task:
#                     monitor_task.cancel()
#                     try:
#                         await monitor_task
#                     except asyncio.CancelledError:
#                         pass
                
#             except Exception as e:
#                 self.get_logger().error(f"客户端运行错误: {e}")
#             finally:
#                 await self.disconnect()

#     def run_websocket_client(self):
#         """在新线程中运行WebSocket客户端"""
#         self.loop = asyncio.new_event_loop()
#         asyncio.set_event_loop(self.loop)
        
#         try:
#             self.loop.run_until_complete(self.run_client())
#         except KeyboardInterrupt:
#             self.get_logger().info("WebSocket客户端被用户中断")
#         except Exception as e:
#             self.get_logger().error(f"WebSocket客户端运行失败: {e}")
#         finally:
#             if not self.loop.is_closed():
#                 self.loop.close()

#     def destroy_node(self):
#         """销毁节点时的清理工作"""
#         self.get_logger().info("正在关闭WebSocket客户端...")
#         if hasattr(self, 'loop') and not self.loop.is_closed():
#             # 创建任务来关闭循环
#             async def close_loop():
#                 self.connected = False
#                 await self.disconnect()
#                 self.loop.stop()
            
#             asyncio.run_coroutine_threadsafe(close_loop(), self.loop)
        
#         super().destroy_node()

# def main(args=None):
#     rclpy.init(args=args)
    
#     try:
#         client = LinuxCNCWebSocketClient()
#         rclpy.spin(client)
#     except KeyboardInterrupt:
#         client.get_logger().info("ROS2节点被用户中断")
#     except Exception as e:
#         client.get_logger().error(f"ROS2节点运行失败: {e}")
#     finally:
#         client.destroy_node()
#         rclpy.shutdown()

# if __name__ == "__main__":
#     main()