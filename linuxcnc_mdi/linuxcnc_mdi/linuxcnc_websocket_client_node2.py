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
        self.async_thread = threading.Thread(target=self.run_async_loop)
        self.async_thread.start()
    
    def run_async_loop(self):
        """运行异步事件循环"""
        asyncio.set_event_loop(self.loop)
        self.loop.run_forever()
    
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
            self.display_status(data)
                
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

    def display_status(self, status=None):
        """格式化显示状态信息"""
        if status is None:
            status = self.last_status
            
        if not status:
            self.get_logger().warn("没有状态信息")
            return
            
        positions = status.get('position', [0, 0, 0, 0, 0, 0])
        homed = status.get('homed', [False, False, False, False, False, False])
        
        status_msg = (
            f"状态: {status.get('state', 'UNKNOWN')}, "
            f"位置: X={positions[0]:.3f}, Y={positions[1]:.3f}, Z={positions[2]:.3f}, "
            f"归零: {homed[:3]}"
        )
        self.get_logger().info(status_msg)

def main(args=None):
    import rclpy
    rclpy.init(args=args)
    node = LinuxCNCWebSocketClient()
    try:
        rclpy.spin(node)
    except KeyboardInterrupt:
        pass
    finally:
        node.destroy_node()
        rclpy.shutdown()

if __name__ == "__main__":
    main()