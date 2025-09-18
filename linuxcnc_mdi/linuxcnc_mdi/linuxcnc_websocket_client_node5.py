#!/usr/bin/env python3
import rclpy
from rclpy.node import Node
import asyncio
import websockets
import json
import time
import threading
from datetime import datetime
import argparse
import sys

class LinuxCNCWebSocketClient(Node):
    def __init__(self):
        super().__init__('linuxcnc_websocket_client')
        self.declare_parameter('server_uri', 'ws://localhost:8765')
        self.declare_parameter('client_type', 'monitor')
        self.declare_parameter('interactive_mode', False)
        
        self.uri = self.get_parameter('server_uri').value
        self.client_type = self.get_parameter('client_type').value
        self.interactive_mode = self.get_parameter('interactive_mode').value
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
        
        # 如果是交互模式，启动交互界面
        if self.interactive_mode:
            self.loop.create_task(self.start_interactive_mode())
    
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

    def display_status(self, status=None):
        """格式化显示状态信息"""
        if status is None:
            status = self.last_status
            
        if not status:
            self.get_logger().warn("没有状态信息")
            return
            
        print("\n" + "="*60)
        print(f"📊 状态更新时间: {datetime.fromtimestamp(status.get('timestamp', time.time())).strftime('%Y-%m-%d %H:%M:%S.%f')[:-3]}")
        print("="*60)
        
        # 解析状态
        state = status.get('state', 'UNKNOWN')
        enabled = "✅" if status.get('enabled', False) else "❌"
        estop = "🔴" if status.get('estop', False) else "🟢"
        
        positions = status.get('position', [0, 0, 0, 0, 0, 0])
        homed = status.get('homed', [False, False, False, False, False, False])
        mode = status.get('mode', 'UNKNOWN')
        
        # 显示基本信息
        print(f"🏭 状态: {state} {estop}")
        print(f"⚡ 使能: {enabled}")
        print(f"🎛️  模式: {mode}")
        
        # 显示位置信息
        print("\n📍 位置信息:")
        axes = ['X', 'Y', 'Z', 'A', 'B', 'C']
        for i, (axis, pos, is_homed) in enumerate(zip(axes, positions, homed)):
            if i < 3 or abs(pos) > 0.001:  # 只显示有值的位置
                home_status = "✅" if is_homed else "❌"
                print(f"  {axis}: {pos:10.3f} mm {home_status}")
        
        # 显示其他信息
        spindle_speed = status.get('spindle_speed', 0)
        feedrate = status.get('feedrate', 0)
        velocity = status.get('velocity', 0)
        tool_number = status.get('tool_number', 0)
        line_number = status.get('line_number', 0)
        
        if spindle_speed > 0:
            print(f"🌀 主轴转速: {spindle_speed:.0f} RPM")
        if feedrate > 0:
            print(f"📏 进给速率: {feedrate:.1f} mm/min")
        if velocity > 0:
            print(f"🚀 当前速度: {velocity:.1f} mm/min")
        if tool_number > 0:
            print(f"🔧 当前刀具: #{tool_number}")
        if line_number > 0:
            print(f"📄 行号: {line_number}")
            
        print("="*60)

    async def start_interactive_mode(self):
        """启动交互式模式"""
        await asyncio.sleep(2)  # 等待连接建立
        
        while self.running:
            print("\n" + "="*40)
            print("🎮 LinuxCNC 交互式客户端")
            print("="*40)
            print("1. 📊 显示当前状态")
            print("2. ⚙️  发送MDI命令")
            print("3. 🚨 急停控制")
            print("4. ⚡ 电源控制")
            print("5. 🏠 轴归零")
            print("6. 🎛️  模式切换")
            print("7. 💓 发送心跳")
            print("8. 📩 订阅主题")
            print("9. 📤 取消订阅")
            print("10. 🔄 自动状态监控")
            print("0. 🔌 退出")
            print("="*40)
            
            try:
                choice = input("请选择操作 (0-10): ").strip()
                
                if choice == '1':
                    status = await self.get_status()
                    self.display_status(status)
                    
                elif choice == '2':
                    if self.client_type == 'monitor':
                        print("❌ 监控客户端无法发送命令")
                        continue
                    command = input("请输入G代码命令: ").strip()
                    if command:
                        result = await self.send_mdi_command(command)
                        print(f"📤 命令结果: {result.get('message', '未知')}")
                    else:
                        print("❌ 命令不能为空")
                        
                elif choice == '3':
                    if self.client_type == 'monitor':
                        print("❌ 监控客户端无法控制急停")
                        continue
                    print("1. 🔴 触发急停")
                    print("2. 🟢 解除急停")
                    action = input("请选择急停操作 (1-2): ").strip()
                    if action == '1':
                        result = await self.set_estop('trigger')
                    elif action == '2':
                        result = await self.set_estop('reset')
                    else:
                        print("❌ 无效选择")
                        continue
                    print(f"🚨 急停操作结果: {result.get('message', '未知')}")
                    
                elif choice == '4':
                    if self.client_type == 'monitor':
                        print("❌ 监控客户端无法控制电源")
                        continue
                    print("1. ⚡ 开启电源")
                    print("2. ⬇️  关闭电源")
                    action = input("请选择电源操作 (1-2): ").strip()
                    if action == '1':
                        result = await self.set_power('on')
                    elif action == '2':
                        result = await self.set_power('off')
                    else:
                        print("❌ 无效选择")
                        continue
                    print(f"⚡ 电源操作结果: {result.get('message', '未知')}")
                    
                elif choice == '5':
                    if self.client_type == 'monitor':
                        print("❌ 监控客户端无法归零")
                        continue
                    axis = input("请输入轴编号 (-1=所有轴, 0=X, 1=Y, 2=Z): ").strip()
                    try:
                        axis = int(axis) if axis else -1
                        result = await self.home_axis(axis)
                        print(f"🏠 归零操作结果: {result.get('message', '未知')}")
                    except ValueError:
                        print("❌ 请输入有效的数字")
                        
                elif choice == '6':
                    if self.client_type == 'monitor':
                        print("❌ 监控客户端无法切换模式")
                        continue
                    print("1. 🖐️  手动模式")
                    print("2. ⌨️  MDI模式")
                    print("3. 🤖 自动模式")
                    mode_choice = input("请选择模式 (1-3): ").strip()
                    mode_map = {'1': 'manual', '2': 'mdi', '3': 'auto'}
                    if mode_choice in mode_map:
                        result = await self.set_mode(mode_map[mode_choice])
                        print(f"🎛️  模式切换结果: {result.get('message', '未知')}")
                    else:
                        print("❌ 无效选择")
                        
                elif choice == '7':
                    await self.send_heartbeat()
                    print("💓 心跳已发送")
                    
                elif choice == '8':
                    topics = input("请输入要订阅的主题(逗号分隔): ").strip().split(',')
                    topics = [t.strip() for t in topics if t.strip()]
                    if topics:
                        await self.subscribe(topics)
                    else:
                        print("❌ 请输入有效的主题")
                        
                elif choice == '9':
                    topics = input("请输入要取消订阅的主题(逗号分隔): ").strip().split(',')
                    topics = [t.strip() for t in topics if t.strip()]
                    if topics:
                        await self.unsubscribe(topics)
                    else:
                        print("❌ 请输入有效的主题")
                        
                elif choice == '10':
                    interval = input("请输入状态更新间隔(秒，默认1秒): ").strip()
                    try:
                        interval = float(interval) if interval else 1.0
                        print("开始自动状态监控，按Ctrl+C停止...")
                        while True:
                            status = await self.get_status()
                            self.display_status(status)
                            await asyncio.sleep(interval)
                    except asyncio.CancelledError:
                        print("\n停止自动状态监控")
                    except ValueError:
                        print("❌ 请输入有效的数字")
                    except KeyboardInterrupt:
                        print("\n停止自动状态监控")
                        
                elif choice == '0':
                    print("👋 再见!")
                    break
                    
                else:
                    print("❌ 无效选项，请重新选择")
                    
            except KeyboardInterrupt:
                print("\n🛑 用户中断操作")
                break
            except Exception as e:
                print(f"❌ 发生错误: {e}")
                
            # 短暂暂停以便查看结果
            await asyncio.sleep(0.5)

    async def run_demo(self):
        """运行演示模式"""
        await asyncio.sleep(2)  # 等待连接建立
        
        try:
            print("开始演示...")
            
            # 获取初始状态
            print("\n获取初始状态:")
            status = await self.get_status()
            self.display_status(status)
            
            await asyncio.sleep(1)
            
            # 发送一些简单的G代码命令
            commands = [
                "G0 X10 Y10 Z5",
                "G1 X20 Y20 Z0 F100",
                "G0 X0 Y0 Z10"
            ]
            
            for cmd in commands:
                print(f"\n发送命令: {cmd}")
                result = await self.send_mdi_command(cmd)
                if result and result.get('status') != 'success':
                    print("命令执行失败，停止演示")
                    break
                    
                # 获取命令执行后的状态
                status = await self.get_status()
                self.display_status(status)
                await asyncio.sleep(2)
                
            print("演示完成")
            
        except Exception as e:
            self.get_logger().error(f"演示过程中出错: {e}")

    def cleanup(self):
        """清理资源"""
        self.running = False
        if self.loop.is_running():
            self.loop.call_soon_threadsafe(self.loop.stop)

def main(args=None):
    rclpy.init(args=args)
    
    # 解析命令行参数
    parser = argparse.ArgumentParser(description='LinuxCNC WebSocket ROS2客户端')
    parser.add_argument('--interactive', action='store_true', help='启动交互模式')
    parser.add_argument('--demo', action='store_true', help='启动演示模式')
    parser.add_argument('--uri', default='ws://localhost:8765', help='服务器地址')
    parser.add_argument('--type', default='monitor', choices=['monitor', 'control', 'admin'], 
                       help='客户端类型')
    
    args = parser.parse_args()
    
    node = LinuxCNCWebSocketClient()
    
    # 设置参数
    node.set_parameters([
        rclpy.Parameter('server_uri', value=args.uri),
        rclpy.Parameter('client_type', value=args.type),
        rclpy.Parameter('interactive_mode', value=args.interactive or args.demo)
    ])
    
    # 如果是演示模式，启动演示
    if args.demo:
        asyncio.get_event_loop().create_task(node.run_demo())
    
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