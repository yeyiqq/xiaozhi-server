import asyncio
import json

import websockets
from config.logger import setup_logging
from core.connection import ConnectionHandler
from config.config_loader import load_config
from core.auth import AuthManager, AuthenticationError
from core.utils.modules_initialize import initialize_modules
from core.utils.util import check_vad_update, check_asr_update

TAG = __name__


class WebSocketServer:
    def __init__(self, config: dict):
        self.config = config
        self.logger = setup_logging()
        self.config_lock = asyncio.Lock()
        modules = initialize_modules(
            self.logger,
            self.config,
            "VAD" in self.config["selected_module"],
            "ASR" in self.config["selected_module"],
            "LLM" in self.config["selected_module"],
            False,
            "Memory" in self.config["selected_module"],
            "Intent" in self.config["selected_module"],
        )
        self._vad = modules["vad"] if "vad" in modules else None
        self._asr = modules["asr"] if "asr" in modules else None
        self._llm = modules["llm"] if "llm" in modules else None
        self._intent = modules["intent"] if "intent" in modules else None
        self._memory = modules["memory"] if "memory" in modules else None

        self.active_connections = set()

        auth_config = self.config["server"].get("auth", {})
        self.auth_enable = auth_config.get("enabled", False)
        # 设备白名单
        self.allowed_devices = set(auth_config.get("allowed_devices", []))
        secret_key = self.config["server"]["auth_key"]
        expire_seconds = auth_config.get("expire_seconds", None)
        self.auth = AuthManager(secret_key=secret_key, expire_seconds=expire_seconds)

    async def start(self):
        try:
            server_config = self.config["server"]
            host = server_config.get("ip", "0.0.0.0")
            port = int(server_config.get("port", 8000))

            self.logger.bind(tag=TAG).info(f"正在启动WebSocket服务器，host={host}, port={port}")
            
            async with websockets.serve(
                self._handle_connection, host, port, process_request=self._http_response
            ):
                from core.utils.util import get_local_ip
                local_ip = get_local_ip()
                self.logger.bind(tag=TAG).info(f"✓ WebSocket服务器已启动，监听地址: {host}:{port}")
                self.logger.bind(tag=TAG).info(f"✓ WebSocket地址: ws://{local_ip}:{port}/xiaozhi/v1/")
                await asyncio.Future()
        except Exception as e:
            self.logger.bind(tag=TAG).error(f"WebSocket服务器启动失败: {e}", exc_info=True)
            raise

    async def _handle_connection(self, websocket):
        """处理WebSocket连接"""
        try:
            # 获取客户端IP
            client_ip = websocket.remote_address[0] if hasattr(websocket, 'remote_address') else "unknown"
            
            # 从websocket.request获取路径（与ConnectionHandler保持一致）
            request_path = websocket.request.path
            
            self.logger.bind(tag=TAG).info(f"收到WebSocket连接请求，来源IP: {client_ip}, 路径: {request_path}")
            
            headers = dict(websocket.request.headers)
            self.logger.bind(tag=TAG).debug(f"WebSocket请求头: {headers}")
            
            # 尝试从 URL 的查询参数中获取 device-id
            from urllib.parse import parse_qs, urlparse
                
            self.logger.bind(tag=TAG).debug(f"WebSocket请求路径: {request_path}")
            parsed_url = urlparse(request_path)
            query_params = parse_qs(parsed_url.query)
            self.logger.bind(tag=TAG).debug(f"WebSocket查询参数: {query_params}")
            
            # 如果headers中没有device-id，从查询参数中获取
            if headers.get("device-id", None) is None:
                if "device-id" not in query_params:
                    error_msg = "缺少device-id参数，请确保URL中包含device-id查询参数"
                    self.logger.bind(tag=TAG).error(error_msg)
                    await websocket.send(f"错误: {error_msg}")
                    await websocket.close()
                    return
                else:
                    device_id = query_params["device-id"][0]
                    websocket.request.headers["device-id"] = device_id
                    self.logger.bind(tag=TAG).info(f"从查询参数获取device-id: {device_id}")
            
            # 如果headers中没有client-id，从查询参数中获取
            if headers.get("client-id", None) is None:
                if "client-id" in query_params:
                    client_id = query_params["client-id"][0]
                    websocket.request.headers["client-id"] = client_id
                    self.logger.bind(tag=TAG).info(f"从查询参数获取client-id: {client_id}")
            
            # 如果查询参数中有authorization，添加到headers
            if "authorization" in query_params:
                authorization = query_params["authorization"][0]
                websocket.request.headers["authorization"] = authorization
                self.logger.bind(tag=TAG).debug(f"从查询参数获取authorization: {authorization[:20]}...")

            # 先认证，后建立连接
            try:
                self.logger.bind(tag=TAG).info("开始WebSocket认证...")
                await self._handle_auth(websocket)
                self.logger.bind(tag=TAG).info("WebSocket认证成功")
            except AuthenticationError as e:
                error_msg = f"WebSocket认证失败: {str(e)}"
                self.logger.bind(tag=TAG).error(error_msg)
                try:
                    await websocket.send(f"认证失败: {str(e)}")
                    await websocket.close()
                except:
                    pass
                return
            except Exception as e:
                error_msg = f"WebSocket认证过程出错: {str(e)}"
                self.logger.bind(tag=TAG).error(error_msg, exc_info=True)
                try:
                    await websocket.send(f"认证错误: {str(e)}")
                    await websocket.close()
                except:
                    pass
                return
            
            # 创建ConnectionHandler时传入当前server实例
            self.logger.bind(tag=TAG).info("创建ConnectionHandler...")
            handler = ConnectionHandler(
                self.config,
                self._vad,
                self._asr,
                self._llm,
                self._memory,
                self._intent,
                self,  # 传入server实例
            )
            self.active_connections.add(handler)
            self.logger.bind(tag=TAG).info(f"WebSocket连接已建立，设备ID: {headers.get('device-id', 'unknown')}")
            
            try:
                await handler.handle_connection(websocket)
            except websockets.exceptions.ConnectionClosed:
                self.logger.bind(tag=TAG).info("WebSocket连接已关闭（正常）")
            except Exception as e:
                self.logger.bind(tag=TAG).error(f"处理WebSocket连接时出错: {e}", exc_info=True)
            finally:
                # 确保从活动连接集合中移除
                self.active_connections.discard(handler)
                self.logger.bind(tag=TAG).info("WebSocket连接处理完成")
        except Exception as e:
            self.logger.bind(tag=TAG).error(f"WebSocket连接处理异常: {e}", exc_info=True)
            try:
                await websocket.close()
            except:
                pass

    async def _http_response(self, path, request_headers):
        """处理HTTP请求（非WebSocket）"""
        # 在websockets 14.2中，process_request接收(path, request_headers)
        # 如果返回None，则允许WebSocket握手继续
        # 如果需要处理HTTP请求，可以返回一个Response对象
        # 但websockets.http.Response在14.2中不存在，所以我们只处理WebSocket请求
        
        connection = request_headers.headers.get("connection", "").lower()
        upgrade = request_headers.headers.get("upgrade", "").lower()
        
        self.logger.bind(tag=TAG).debug(f"收到HTTP请求: path={path}, connection={connection}, upgrade={upgrade}")
        
        # 检查是否为 WebSocket 升级请求
        if connection == "upgrade" and upgrade == "websocket":
            # 如果是 WebSocket 请求，返回 None 允许握手继续
            self.logger.bind(tag=TAG).debug(f"允许WebSocket握手继续: {path}")
            return None
        else:
            # 如果是普通 HTTP 请求，返回 None 让websockets库处理
            # 在websockets 14.2中，如果没有process_request或返回None，会返回默认的HTTP响应
            self.logger.bind(tag=TAG).debug(f"普通HTTP请求，返回None: {path}")
            return None

    async def update_config(self) -> bool:
        """更新服务器配置并重新初始化组件

        Returns:
            bool: 更新是否成功
        """
        try:
            async with self.config_lock:
                # 重新加载本地配置文件
                new_config = load_config()
                if new_config is None:
                    self.logger.bind(tag=TAG).error("重新加载配置失败")
                    return False
                self.logger.bind(tag=TAG).info(f"重新加载配置成功")
                # 检查 VAD 和 ASR 类型是否需要更新
                update_vad = check_vad_update(self.config, new_config)
                update_asr = check_asr_update(self.config, new_config)
                self.logger.bind(tag=TAG).info(
                    f"检查VAD和ASR类型是否需要更新: {update_vad} {update_asr}"
                )
                # 更新配置
                self.config = new_config
                # 重新初始化组件
                modules = initialize_modules(
                    self.logger,
                    new_config,
                    update_vad,
                    update_asr,
                    "LLM" in new_config["selected_module"],
                    False,
                    "Memory" in new_config["selected_module"],
                    "Intent" in new_config["selected_module"],
                )

                # 更新组件实例
                if "vad" in modules:
                    self._vad = modules["vad"]
                if "asr" in modules:
                    self._asr = modules["asr"]
                if "llm" in modules:
                    self._llm = modules["llm"]
                if "intent" in modules:
                    self._intent = modules["intent"]
                if "memory" in modules:
                    self._memory = modules["memory"]
                self.logger.bind(tag=TAG).info(f"更新配置任务执行完毕")
                return True
        except Exception as e:
            self.logger.bind(tag=TAG).error(f"更新服务器配置失败: {str(e)}")
            return False

    async def _handle_auth(self, websocket):
        """处理WebSocket认证"""
        headers = dict(websocket.request.headers)
        device_id = headers.get("device-id", None)
        client_id = headers.get("client-id", None)
        
        self.logger.bind(tag=TAG).debug(f"认证检查: auth_enable={self.auth_enable}, device_id={device_id}, client_id={client_id}")
        
        # 如果未启用认证，直接放行
        if not self.auth_enable:
            self.logger.bind(tag=TAG).debug("认证未启用，直接放行")
            return
        
        # 如果启用认证
        if self.allowed_devices and device_id in self.allowed_devices:
            # 如果属于白名单内的设备，不校验token，直接放行
            self.logger.bind(tag=TAG).info(f"设备 {device_id} 在白名单中，直接放行")
            return
        else:
            # 否则校验token
            token = headers.get("authorization", "")
            if not token:
                raise AuthenticationError("Missing Authorization header")
            
            if token.startswith("Bearer "):
                token = token[7:]  # 移除'Bearer '前缀
            elif token.startswith("bearer "):
                token = token[7:]  # 移除'bearer '前缀（兼容小写）
            
            if not token:
                raise AuthenticationError("Token为空")
            
            # 进行认证
            self.logger.bind(tag=TAG).debug(f"验证token: token={token[:20]}..., client_id={client_id}, device_id={device_id}")
            auth_success = self.auth.verify_token(
                token, client_id=client_id, username=device_id
            )
            if not auth_success:
                raise AuthenticationError("Token验证失败")
            self.logger.bind(tag=TAG).info("Token验证成功")
