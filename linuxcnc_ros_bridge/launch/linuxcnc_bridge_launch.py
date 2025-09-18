"""
ROS2 Launch 文件
一次性启动三个节点：状态、命令、事件
"""

from launch import LaunchDescription
from launch_ros.actions import Node

def generate_launch_description():
    return LaunchDescription([
        Node(
            package='linuxcnc_ros_bridge',
            executable='linuxcnc_status_node',
            name='linuxcnc_status_node',
            output='screen',
            parameters=[{'server_uri': 'ws://localhost:8765'}]  # WebSocket 服务器地址
        ),
        Node(
            package='linuxcnc_ros_bridge',
            executable='linuxcnc_command_node',
            name='linuxcnc_command_node',
            output='screen',
            parameters=[{'server_uri': 'ws://localhost:8765'}]
        ),
        Node(
            package='linuxcnc_ros_bridge',
            executable='linuxcnc_event_node',
            name='linuxcnc_event_node',
            output='screen',
            parameters=[{'server_uri': 'ws://localhost:8765'}]
        ),
    ])
