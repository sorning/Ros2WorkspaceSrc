# from setuptools import find_packages, setup

# package_name = 'linuxcnc_mdi'

# setup(
#     name=package_name,
#     version='0.0.0',
#     packages=find_packages(exclude=['test']),
#     data_files=[
#         ('share/ament_index/resource_index/packages',
#             ['resource/' + package_name]),
#         ('share/' + package_name, ['package.xml']),
#     ],
#     install_requires=['setuptools'],
#     zip_safe=True,
#     maintainer='root',
#     maintainer_email='root@todo.todo',
#     description='TODO: Package description',
#     license='TODO: License declaration',
#     tests_require=['pytest'],
#     entry_points={
#         'console_scripts': [
#             'websocket_client = linuxcnc_mdi.websocket_client:main',
#         ],
#     },
# )




from setuptools import setup
import os
from glob import glob

package_name = 'linuxcnc_mdi'

setup(
    name=package_name,
    version='0.0.0',
    packages=[package_name],
    data_files=[
        ('share/ament_index/resource_index/packages',
            ['resource/' + package_name]),
        ('share/' + package_name, ['package.xml']),
    ],
    install_requires=['setuptools'],
    zip_safe=True,
    maintainer='Your Name',
    maintainer_email='your-email@example.com',
    description='LinuxCNC MDI WebSocket Client for ROS2',
    license='Apache-2.0',
    tests_require=['pytest'],
    entry_points={
        'console_scripts': [
            'linuxcnc_websocket_client = linuxcnc_mdi.linuxcnc_websocket_client_node:main',
            'mdi_command = linuxcnc_mdi.mdi_command:main',  # 可选：添加一个简单的命令行工具
        ],
    },
)