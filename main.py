#导入相关模块
import serial
import time
import socket
import threading
import logging
import os
from datetime import datetime

# 全局配置
DEBUG_MODE = True   # 调试模式开关：True=控制台输出，False=仅日志文件

"""
使用说明：
1. DEBUG_MODE = True  : 程序输出到控制台（开发调试时使用）
2. DEBUG_MODE = False : 程序输出保存到日志文件 UtoS_F.log(生产环境使用)

日志文件位置：程序所在目录下的 UtoS_F.log
日志内容包含：时间戳、日志级别、服务名称、消息内容
"""

# 配置串口和端口
SERVICES = [
    {
        'serial_port': '/dev/ttyS4',
        'socket_port': 50001,
        'name': 'module9602',
        # 可选：自定义缓冲配置
        'buffer_config': {
            'timeout': 0.05,    # 50毫秒超时
            'min_size': 1,      # 最小1字节
            'max_size': 4096    # 最大4KB
        }
    },
    {
        'serial_port': '/dev/ttyS8', 
        'socket_port': 50002,
        'name': 'module9523',
        # 可选：针对不同协议的缓冲配置
        'buffer_config': {
            'timeout': 0.1,     # 100毫秒超时（适合慢速设备）
            'min_size': 1,
            'max_size': 2048    # 2KB缓冲
        }
    }
]

# 日志系统配置
def setup_logging():
    """配置日志系统"""
    # 获取程序所在目录
    script_dir = os.path.dirname(os.path.abspath(__file__))
    # 获取程序名（不含扩展名）
    script_name = os.path.splitext(os.path.basename(__file__))[0]
    # 日志文件路径
    log_file = os.path.join(script_dir, f"{script_name}.log")
    
    # 配置日志格式
    log_format = '%(asctime)s - %(levelname)s - %(message)s'
    
    if DEBUG_MODE:
        # 调试模式：输出到控制台
        logging.basicConfig(
            level=logging.INFO,
            format=log_format,
            handlers=[
                logging.StreamHandler()  # 控制台输出
            ]
        )
    else:
        # 生产模式：输出到文件
        logging.basicConfig(
            level=logging.INFO,
            format=log_format,
            handlers=[
                logging.FileHandler(log_file, encoding='utf-8')  # 文件输出
            ]
        )
        # 在文件模式下，添加程序启动分隔符
        logging.info("=" * 80)
        logging.info(f"程序启动 - {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
        logging.info("=" * 80)

def log_print(message, level='INFO', service_name=None):
    """
    统一的日志输出函数
    
    Args:
        message: 消息内容
        level: 日志级别 ('INFO', 'ERROR', 'WARNING', 'DEBUG')
        service_name: 服务名称（可选）
    """
    if service_name:
        formatted_message = f"[{service_name}] {message}"
    else:
        formatted_message = message
    
    if DEBUG_MODE:
        # 调试模式：直接打印到控制台（保持原有输出格式）
        print(formatted_message)
    
    # 记录到日志文件
    if level.upper() == 'ERROR':
        logging.error(formatted_message)
    elif level.upper() == 'WARNING':
        logging.warning(formatted_message)
    elif level.upper() == 'DEBUG':
        logging.debug(formatted_message)
    else:
        logging.info(formatted_message)

class UARTSocketBridge:
    """UART到Socket桥接服务类"""
    
    def __init__(self, serial_port: str, socket_port: int, service_name: str):
        self.serial_port = serial_port
        self.socket_port = socket_port
        self.service_name = service_name
        self.host = '0.0.0.0'
        self.baudrate = 19200
        
        # 串口连接
        self.com = None
        
        # 客户端管理
        self.current_client = None
        self.current_client_lock = threading.Lock()
        self.current_stop_event = None
        
        # 服务器socket
        self.server_socket = None
        
        # UART数据缓冲配置
        self.uart_buffer = bytearray()  # 数据缓冲区
        self.last_receive_time = 0      # 最后接收数据的时间
        self.buffer_timeout = 0.05      # 缓冲超时时间（50毫秒）
        self.min_buffer_size = 1        # 最小缓冲大小
        self.max_buffer_size = 4096     # 最大缓冲大小
        self.buffer_lock = threading.Lock()  # 缓冲区锁
        
    def init_serial(self):
        """初始化串口连接"""
        try:
            self.com = serial.Serial(self.serial_port, self.baudrate)
            log_print(f"串口 {self.serial_port} 初始化成功", 'INFO', self.service_name)
            return True
        except Exception as e:
            log_print(f"串口 {self.serial_port} 初始化失败: {e}", 'ERROR', self.service_name)
            return False
    
    def disconnect_current_client(self):
        """断开当前客户端连接并发送提示消息"""
        with self.current_client_lock:
            if self.current_client is not None and self.current_stop_event is not None:
                try:
                    # 发送断开提示消息
                    disconnect_msg = f"[{self.service_name}] 新客户端已连接，您的连接将被断开。\n".encode('utf-8')
                    self.current_client.send(disconnect_msg)
                    time.sleep(0.1)  # 给客户端一点时间接收消息
                except:
                    pass  # 如果发送失败，忽略错误
                
                # 设置停止事件来终止相关线程
                self.current_stop_event.set()
                
                # 给线程一点时间来响应stop_event
                time.sleep(0.05)
                
                try:
                    self.current_client.close()
                except:
                    pass
                
                # 清空UART缓冲区，避免数据残留
                self.clear_uart_buffer()
                
                log_print("已断开之前的客户端连接", 'INFO', self.service_name)

    def is_frame_complete(self, data: bytearray) -> bool:
        """
        检查数据帧是否完整
        这里提供几种常见的帧完整性检查方式，可以根据具体协议调整
        """
        if len(data) == 0:
            return False
        
        # 方式1: 检查常见的帧结束符
        frame_endings = [
            b'\r\n',      # CRLF结尾
            b'\n',        # LF结尾
            b'\r',        # CR结尾
            b'\x03',      # ETX (End of Text)
            b'\x04',      # EOT (End of Transmission)
            b'\x1A',      # SUB (Substitute/EOF)
        ]
        
        for ending in frame_endings:
            if data.endswith(ending):
                return True
        
        # 方式2: 检查是否达到最大缓冲区大小（避免无限等待）
        if len(data) >= self.max_buffer_size:
            return True
        
        # 方式3: 如果数据看起来是JSON/XML等结构化数据
        try:
            data_str = data.decode('utf-8', errors='ignore')
            # 检查JSON完整性
            if data_str.strip().startswith('{') and data_str.strip().endswith('}'):
                return True
            if data_str.strip().startswith('[') and data_str.strip().endswith(']'):
                return True
            # 检查XML完整性
            if data_str.strip().startswith('<') and data_str.strip().endswith('>'):
                return True
        except:
            pass
        
        return False

    def should_flush_buffer(self) -> bool:
        """检查是否应该刷新缓冲区（基于时间或大小）"""
        current_time = time.time()
        
        # 超时检查
        if (self.last_receive_time > 0 and 
            current_time - self.last_receive_time > self.buffer_timeout):
            return True
        
        # 大小检查
        if len(self.uart_buffer) >= self.max_buffer_size:
            return True
        
        return False

    def set_buffer_config(self, timeout: float = 0.05, min_size: int = 1, max_size: int = 4096):
        """
        设置缓冲区配置参数
        
        Args:
            timeout: 缓冲超时时间（秒），默认50毫秒
            min_size: 最小缓冲大小（字节）
            max_size: 最大缓冲大小（字节）
        """
        self.buffer_timeout = timeout
        self.min_buffer_size = min_size
        self.max_buffer_size = max_size
        log_print(f"缓冲配置更新: 超时={timeout*1000:.0f}ms, 最小={min_size}字节, 最大={max_size}字节", 'INFO', self.service_name)

    def clear_uart_buffer(self):
        """清空UART缓冲区"""
        with self.buffer_lock:
            self.uart_buffer.clear()
            self.last_receive_time = 0

    def uart_to_socket(self, client_socket, stop_event):
        """从UART读取数据并发送到socket客户端（带智能缓冲）"""
        while not stop_event.is_set():
            try:
                # 检查stop_event和socket连接状态
                if stop_event.is_set():
                    break
                
                # 检查socket是否仍然有效
                try:
                    client_socket.getpeername()  # 如果socket已关闭，这会抛出异常
                except:
                    break
                
                # 从UART读取新数据
                if self.com and self.com.in_waiting:
                    new_data = self.com.read(self.com.in_waiting)
                    if new_data:
                        with self.buffer_lock:
                            # 将新数据添加到缓冲区
                            self.uart_buffer.extend(new_data)
                            self.last_receive_time = time.time()
                            
                            # 检查是否有完整的数据帧或需要刷新缓冲区
                            if (self.is_frame_complete(self.uart_buffer) or 
                                self.should_flush_buffer()):
                                
                                # 发送缓冲区中的所有数据
                                if len(self.uart_buffer) > 0 and not stop_event.is_set():
                                    data_to_send = bytes(self.uart_buffer)
                                    client_socket.send(data_to_send)
                                    
                                    # 清空缓冲区
                                    self.uart_buffer.clear()
                                    self.last_receive_time = 0
                
                # 即使没有新数据，也要检查缓冲区是否需要刷新（超时情况）
                with self.buffer_lock:
                    if (len(self.uart_buffer) > 0 and 
                        self.should_flush_buffer() and 
                        not stop_event.is_set()):
                        
                        data_to_send = bytes(self.uart_buffer)
                        client_socket.send(data_to_send)
                        
                        # 清空缓冲区
                        self.uart_buffer.clear()
                        self.last_receive_time = 0
                        
            except (ConnectionResetError, ConnectionAbortedError, OSError) as e:
                # 连接已断开，正常退出，不打印错误信息
                break
            except Exception as e:
                # 只有在stop_event未设置时才打印错误，避免因正常断开产生误导性错误信息
                if not stop_event.is_set():
                    log_print(f"UART到Socket错误: {e}", 'ERROR', self.service_name)
                stop_event.set()
                break
            time.sleep(0.001)  # 短暂休眠减少CPU使用

    def socket_to_uart(self, client_socket, stop_event):
        """从socket客户端读取数据并发送到UART"""
        while not stop_event.is_set():
            try:
                # 检查stop_event
                if stop_event.is_set():
                    break
                
                # 检查socket是否仍然有效
                try:
                    client_socket.getpeername()  # 如果socket已关闭，这会抛出异常
                except:
                    break
                
                client_socket.settimeout(0.1)  # 设置超时，使其能响应stop_event
                data = client_socket.recv(1024)
                if not data:  # 客户端断开连接
                    log_print("客户端断开连接", 'INFO', self.service_name)
                    stop_event.set()
                    break
                if self.com and not stop_event.is_set():
                    self.com.write(data)
            except socket.timeout:
                continue  # 超时则继续循环，检查stop_event
            except (ConnectionResetError, ConnectionAbortedError, OSError) as e:
                # 连接已断开，正常退出，不打印错误信息
                break
            except Exception as e:
                # 只有在stop_event未设置时才打印错误，避免因正常断开产生误导性错误信息
                if not stop_event.is_set():
                    log_print(f"Socket到UART错误: {e}", 'ERROR', self.service_name)
                stop_event.set()
                break

    def handle_client(self, client_socket, addr):
        """处理单个客户端连接"""
        log_print(f"新客户端连接: {addr}", 'INFO', self.service_name)
        
        # 断开之前的客户端
        self.disconnect_current_client()
        
        # 设置新的当前客户端
        with self.current_client_lock:
            self.current_client = client_socket
            self.current_stop_event = threading.Event()
            stop_event = self.current_stop_event
        
        # 发送欢迎消息
        try:
            welcome_msg = f"[{self.service_name}] 连接成功！\n".encode('utf-8')
            client_socket.send(welcome_msg)
        except:
            pass
        
        # 创建两个线程处理双向数据转发
        uart_to_socket_thread = threading.Thread(
            target=self.uart_to_socket, 
            args=(client_socket, stop_event)
        )
        socket_to_uart_thread = threading.Thread(
            target=self.socket_to_uart, 
            args=(client_socket, stop_event)
        )
        
        uart_to_socket_thread.daemon = True
        socket_to_uart_thread.daemon = True
        
        uart_to_socket_thread.start()
        socket_to_uart_thread.start()
        
        # 等待线程结束
        uart_to_socket_thread.join()
        socket_to_uart_thread.join()
        
        # 清理当前客户端引用
        with self.current_client_lock:
            if self.current_client == client_socket:
                self.current_client = None
                self.current_stop_event = None
        
        try:
            client_socket.close()
        except:
            pass
        log_print(f"客户端 {addr} 断开连接", 'INFO', self.service_name)

    def start_server(self):
        """启动Socket服务器"""
        if not self.init_serial():
            return False
            
        try:
            # 创建socket服务器
            self.server_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            self.server_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            self.server_socket.bind((self.host, self.socket_port))
            self.server_socket.listen(1)
            
            log_print(f"服务器启动，监听端口 {self.socket_port}", 'INFO', self.service_name)
            log_print(f"连接串口 {self.serial_port}", 'INFO', self.service_name)
            log_print(f"UART缓冲配置: 超时={self.buffer_timeout*1000:.0f}ms, 最大={self.max_buffer_size}字节", 'INFO', self.service_name)
            log_print("注意：只允许一个客户端连接，新客户端连接时会断开之前的连接", 'INFO', self.service_name)
            
            while True:
                try:
                    client_socket, addr = self.server_socket.accept()
                    # 为每个客户端创建新的处理线程
                    client_thread = threading.Thread(
                        target=self.handle_client, 
                        args=(client_socket, addr)
                    )
                    client_thread.daemon = True
                    client_thread.start()
                    
                except Exception as e:
                    log_print(f"服务器错误: {e}", 'ERROR', self.service_name)
                    continue
                    
        except KeyboardInterrupt:
            log_print("服务器关闭", 'INFO', self.service_name)
        except Exception as e:
            log_print(f"启动失败: {e}", 'ERROR', self.service_name)
            return False
        finally:
            self.cleanup()
        
        return True
    
    def cleanup(self):
        """清理资源"""
        # 断开当前客户端
        self.disconnect_current_client()
        
        try:
            if self.server_socket:
                self.server_socket.close()
        except:
            pass
            
        try:
            if self.com:
                self.com.close()
        except:
            pass

def start_bridge_service(service_config):
    """启动单个桥接服务"""
    bridge = UARTSocketBridge(
        service_config['serial_port'],
        service_config['socket_port'], 
        service_config['name']
    )
    
    # 应用自定义缓冲配置（如果提供）
    if 'buffer_config' in service_config:
        config = service_config['buffer_config']
        bridge.set_buffer_config(
            timeout=config.get('timeout', 0.05),
            min_size=config.get('min_size', 1),
            max_size=config.get('max_size', 4096)
        )
    
    bridge.start_server()

def main():
    """主函数，启动所有桥接服务"""
    # 初始化日志系统
    setup_logging()
    
    log_print("=== UART到Socket桥接服务启动 ===")
    log_print(f"将启动 {len(SERVICES)} 个服务:")
    
    for service in SERVICES:
        log_print(f"  - {service['name']}: {service['serial_port']} -> 端口{service['socket_port']}")
    
    log_print("\n按 Ctrl+C 退出所有服务\n")
    
    # 为每个服务创建独立的线程
    service_threads = []
    
    for service_config in SERVICES:
        thread = threading.Thread(target=start_bridge_service, args=(service_config,))
        thread.daemon = True
        service_threads.append(thread)
        thread.start()
        time.sleep(0.5)  # 短暂延迟，让服务依次启动
    
    try:
        # 等待所有线程
        for thread in service_threads:
            thread.join()
    except KeyboardInterrupt:
        log_print("\n=== 正在关闭所有服务 ===")

if __name__ == "__main__":
    main()