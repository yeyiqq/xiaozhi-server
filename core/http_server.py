import asyncio
from aiohttp import web
from config.logger import setup_logging
from core.api.ota_handler import OTAHandler
from core.api.vision_handler import VisionHandler

TAG = __name__
class SimpleHttpServer:
    def __init__(self, config: dict):
        self.config = config
        self.logger = setup_logging()
        self.ota_handler = OTAHandler(config)
        self.vision_handler = VisionHandler(config)

    def _get_websocket_url(self, local_ip: str, port: int) -> str:
        """获取websocket地址
        Args:
            local_ip: 本地IP地址
            port: 端口号
        Returns:
            str: websocket地址
        """
        server_config = self.config["server"]
        websocket_config = server_config.get("websocket")

        if websocket_config and "你" not in websocket_config:
            return websocket_config
        else:
            return f"ws://{local_ip}:{port}/xiaozhi/v1/"

    async def start(self):
        try:
            self.logger.bind(tag=TAG).info("开始启动HTTP服务器...")
            server_config = self.config["server"]
            host = server_config.get("ip", "0.0.0.0")
            port = int(server_config.get("http_port", 8003))

            self.logger.bind(tag=TAG).info(f"HTTP服务器配置: host={host}, port={port}")

            if not port:
                self.logger.bind(tag=TAG).warning("HTTP端口未配置，跳过HTTP服务器启动")
                return

            self.logger.bind(tag=TAG).info("创建web.Application...")
            app = web.Application()

            # 注册OTA路由
            self.logger.bind(tag=TAG).info("注册OTA路由: GET/POST/OPTIONS /xiaozhi/ota/")
            app.add_routes(
                [
                    web.get("/xiaozhi/ota/", self.ota_handler.handle_get),
                    web.post("/xiaozhi/ota/", self.ota_handler.handle_post),
                    web.options("/xiaozhi/ota/", self.ota_handler.handle_post),
                ]
            )

            # 添加路由
            self.logger.bind(tag=TAG).info("注册视觉分析路由: GET/POST/OPTIONS /mcp/vision/explain")
            app.add_routes(
                [
                    web.get("/mcp/vision/explain", self.vision_handler.handle_get),
                    web.post("/mcp/vision/explain", self.vision_handler.handle_post),
                    web.options("/mcp/vision/explain", self.vision_handler.handle_post),
                ]
            )

            # 运行服务
            self.logger.bind(tag=TAG).info("创建AppRunner...")
            runner = web.AppRunner(app)
            await runner.setup()
            self.logger.bind(tag=TAG).info(f"启动TCPSite，监听 {host}:{port}...")
            site = web.TCPSite(runner, host, port)
            await site.start()
            
            from core.utils.util import get_local_ip
            local_ip = get_local_ip()
            
            self.logger.bind(tag=TAG).info(
                f"✓ HTTP服务器已启动，监听地址: {host}:{port}"
            )
            self.logger.bind(tag=TAG).info(
                f"✓ OTA接口地址: http://{local_ip}:{port}/xiaozhi/ota/"
            )
            self.logger.bind(tag=TAG).info(
                f"✓ 视觉分析接口地址: http://{local_ip}:{port}/mcp/vision/explain"
            )

            # 保持服务运行
            self.logger.bind(tag=TAG).info("HTTP服务器运行中...")
            while True:
                await asyncio.sleep(3600)  # 每隔 1 小时检查一次
        except OSError as e:
            if "Address already in use" in str(e) or "address is already in use" in str(e).lower():
                self.logger.bind(tag=TAG).error(f"端口 {port} 已被占用！请检查是否有其他程序在使用该端口")
                self.logger.bind(tag=TAG).error(f"错误详情: {e}")
            else:
                self.logger.bind(tag=TAG).error(f"HTTP服务器启动失败 (OSError): {e}", exc_info=True)
            raise
        except Exception as e:
            self.logger.bind(tag=TAG).error(f"HTTP服务器启动失败: {e}", exc_info=True)
            raise
