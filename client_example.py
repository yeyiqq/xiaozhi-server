#!/usr/bin/env python3
"""
小智服务器客户端示例
用于在另一台电脑上连接xiaozhi-server，发送语音和文字数据
"""

import websocket
import json
import base64
import threading
import time
import requests
import sys

class XiaozhiClient:
    def __init__(self, server_ip, server_port, device_id, client_id):
        """
        初始化客户端
        
        Args:
            server_ip: 服务器IP地址
            server_port: OTA端口（HTTP服务器端口）
            device_id: 设备ID（如MAC地址）
            client_id: 客户端ID
        """
        self.server_ip = server_ip
        self.server_port = server_port
        self.device_id = device_id
        self.client_id = client_id
        self.ws = None
        self.token = None
        self.connected = False
        
    def get_ota_config(self):
        """获取OTA配置"""
        ota_url = f"http://{self.server_ip}:{self.server_port}/xiaozhi/ota/"
        
        headers = {
            "Content-Type": "application/json",
            "Device-Id": self.device_id,
            "Client-Id": self.client_id
        }
        
        data = {
            "version": 0,
            "uuid": "",
            "application": {
                "name": "xiaozhi-client",
                "version": "1.0.0",
                "compile_time": "2025-01-01 10:00:00",
                "idf_version": "4.4.3",
                "elf_sha256": "1234567890abcdef1234567890abcdef1234567890abcdef"
            },
            "ota": { "label": "xiaozhi-client" },
            "board": {
                "type": "xiaozhi-client",
                "ssid": "xiaozhi-client",
                "rssi": 0,
                "channel": 0,
                "ip": "192.168.1.100",
                "mac": self.device_id
            },
            "flash_size": 0,
            "minimum_free_heap_size": 0,
            "mac_address": self.device_id,
            "chip_model_name": "",
            "chip_info": { "model": 0, "cores": 0, "revision": 0, "features": 0 },
            "partition_table": [{ "label": "", "type": 0, "subtype": 0, "address": 0, "size": 0 }]
        }
        
        try:
            response = requests.post(ota_url, headers=headers, json=data, timeout=10)
            if response.status_code == 200:
                result = response.json()
                self.token = result.get("websocket", {}).get("token", "")
                ws_url = result.get("websocket", {}).get("url", "")
                print(f"✓ OTA配置获取成功")
                print(f"  WebSocket URL: {ws_url}")
                if self.token:
                    print(f"  Token: {self.token[:20]}...")
                return ws_url
            else:
                raise Exception(f"OTA请求失败: {response.status_code} {response.text}")
        except Exception as e:
            print(f"✗ OTA配置获取失败: {e}")
            raise
    
    def on_message(self, ws, message):
        """处理接收到的消息"""
        try:
            # 尝试解析JSON消息
            if isinstance(message, str):
                data = json.loads(message)
                msg_type = data.get("type")
                
                if msg_type == "stt":
                    # 语音识别结果
                    text = data.get("text", "")
                    print(f"🎤 STT: {text}")
                    
                elif msg_type == "tts":
                    # 文本转语音
                    state = data.get("state")
                    if state == "start":
                        print("🔊 TTS: 开始播放")
                    elif state == "audio":
                        # 解码base64音频数据
                        audio_data = base64.b64decode(data.get("audio", ""))
                        # 保存音频到文件
                        with open("tts_audio.pcm", "ab") as f:
                            f.write(audio_data)
                        print(f"🔊 TTS: 收到音频数据，长度: {len(audio_data)} 字节")
                    elif state == "stop":
                        print("🔊 TTS: 停止播放")
                        
                elif msg_type == "error":
                    # 错误消息
                    error_msg = data.get("message", "")
                    print(f"❌ 错误: {error_msg}")
            else:
                # 二进制消息（通常是音频数据）
                print(f"📦 收到二进制消息，长度: {len(message)} 字节")
        except Exception as e:
            print(f"❌ 处理消息时出错: {e}")
    
    def on_error(self, ws, error):
        """处理错误"""
        print(f"❌ WebSocket错误: {error}")
        self.connected = False
    
    def on_close(self, ws, close_status_code, close_msg):
        """连接关闭"""
        print("🔌 WebSocket连接已关闭")
        self.connected = False
    
    def on_open(self, ws):
        """连接打开"""
        print("✓ WebSocket连接已建立")
        self.connected = True
    
    def connect(self):
        """建立WebSocket连接"""
        try:
            # 获取OTA配置
            ws_url = self.get_ota_config()
            
            # 构建完整的WebSocket URL
            from urllib.parse import urlparse, urlunparse, parse_qs, urlencode
            
            parsed_url = urlparse(ws_url)
            query_params = parse_qs(parsed_url.query)
            query_params['device-id'] = [self.device_id]
            query_params['client-id'] = [self.client_id]
            if self.token:
                query_params['authorization'] = [self.token]
            
            new_query = urlencode(query_params, doseq=True)
            full_url = urlunparse((
                parsed_url.scheme,
                parsed_url.netloc,
                parsed_url.path,
                parsed_url.params,
                new_query,
                parsed_url.fragment
            ))
            
            print(f"🔗 正在连接: {full_url}")
            
            # 创建WebSocket连接
            self.ws = websocket.WebSocketApp(
                full_url,
                on_message=self.on_message,
                on_error=self.on_error,
                on_close=self.on_close,
                on_open=self.on_open
            )
            
            # 在后台线程中运行
            wst = threading.Thread(target=self.ws.run_forever)
            wst.daemon = True
            wst.start()
            
            # 等待连接建立
            timeout = 10
            start_time = time.time()
            while not self.connected and (time.time() - start_time) < timeout:
                time.sleep(0.1)
            
            if not self.connected:
                raise Exception("连接超时")
                
        except Exception as e:
            print(f"✗ 连接失败: {e}")
            raise
    
    def send_text(self, text, speaker=None):
        """
        发送文字消息
        
        Args:
            text: 文本内容
            speaker: 说话人名称（可选）
        """
        if not self.connected:
            print("❌ 未连接到服务器")
            return
        
        if speaker:
            # 带说话人信息
            speaker_text = {
                "speaker": speaker,
                "content": text
            }
            text = json.dumps(speaker_text)
        
        message = {
            "type": "listen",
            "state": "detect",
            "text": text
        }
        
        try:
            self.ws.send(json.dumps(message))
            print(f"📤 已发送文字消息: {text}")
        except Exception as e:
            print(f"❌ 发送消息失败: {e}")
    
    def send_audio(self, audio_data):
        """
        发送音频数据（二进制）
        
        Args:
            audio_data: 音频数据（bytes）
        """
        if not self.connected:
            print("❌ 未连接到服务器")
            return
        
        try:
            self.ws.send(audio_data, opcode=websocket.ABNF.OPCODE_BINARY)
            print(f"📤 已发送音频数据，长度: {len(audio_data)} 字节")
        except Exception as e:
            print(f"❌ 发送音频失败: {e}")
    
    def send_vad_start(self):
        """发送VAD开始消息"""
        if not self.connected:
            print("❌ 未连接到服务器")
            return
        
        message = {
            "type": "listen",
            "state": "start"
        }
        try:
            self.ws.send(json.dumps(message))
            print("📤 已发送VAD开始消息")
        except Exception as e:
            print(f"❌ 发送消息失败: {e}")
    
    def send_vad_stop(self):
        """发送VAD停止消息"""
        if not self.connected:
            print("❌ 未连接到服务器")
            return
        
        message = {
            "type": "listen",
            "state": "stop"
        }
        try:
            self.ws.send(json.dumps(message))
            print("📤 已发送VAD停止消息")
        except Exception as e:
            print(f"❌ 发送消息失败: {e}")
    
    def close(self):
        """关闭连接"""
        if self.ws:
            self.ws.close()
            self.connected = False


def main():
    """主函数"""
    # 配置参数
    SERVER_IP = "192.168.1.177"  # 服务器IP地址
    SERVER_PORT = 7721  # OTA端口（HTTP服务器端口）
    DEVICE_ID = "3B:87:FE:6C:93:F2"  # 设备ID（如MAC地址）
    CLIENT_ID = "xiaozhi-client"  # 客户端ID
    
    # 从命令行参数获取配置
    if len(sys.argv) >= 2:
        SERVER_IP = sys.argv[1]
    if len(sys.argv) >= 3:
        SERVER_PORT = int(sys.argv[2])
    if len(sys.argv) >= 4:
        DEVICE_ID = sys.argv[3]
    if len(sys.argv) >= 5:
        CLIENT_ID = sys.argv[4]
    
    print("=" * 50)
    print("小智服务器客户端示例")
    print("=" * 50)
    print(f"服务器地址: {SERVER_IP}:{SERVER_PORT}")
    print(f"设备ID: {DEVICE_ID}")
    print(f"客户端ID: {CLIENT_ID}")
    print("=" * 50)
    
    # 创建客户端
    client = XiaozhiClient(SERVER_IP, SERVER_PORT, DEVICE_ID, CLIENT_ID)
    
    try:
        # 建立连接
        client.connect()
        
        # 等待连接建立
        time.sleep(2)
        
        # 示例1: 发送文字消息
        print("\n示例1: 发送文字消息")
        client.send_text("请打开灯")
        time.sleep(3)
        
        # 示例2: 发送带说话人信息的文字消息
        # print("\n示例2: 发送带说话人信息的文字消息")
        # client.send_text("请打开灯", speaker="张三")
        # time.sleep(3)
        
        # 示例3: 发送音频数据
        # print("\n示例3: 发送音频数据")
        # try:
        #     with open("audio.pcm", "rb") as f:
        #         audio_data = f.read()
        #     client.send_audio(audio_data)
        #     time.sleep(3)
        # except FileNotFoundError:
        #     print("❌ 音频文件不存在: audio.pcm")
        
        # 示例4: 发送VAD状态消息
        # print("\n示例4: 发送VAD状态消息")
        # client.send_vad_start()
        # time.sleep(1)
        # client.send_vad_stop()
        # time.sleep(3)
        
        # 保持连接
        print("\n按 Ctrl+C 退出...")
        try:
            while True:
                time.sleep(1)
        except KeyboardInterrupt:
            print("\n正在断开连接...")
            
    except Exception as e:
        print(f"❌ 错误: {e}")
    finally:
        client.close()


if __name__ == "__main__":
    main()
