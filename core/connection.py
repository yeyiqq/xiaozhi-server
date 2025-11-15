import os
import sys
import copy
import json
import uuid
import time
import queue
import asyncio
import threading
import traceback
import subprocess
import logging
import websockets

from core.utils.util import (
    extract_json_from_string,
    check_vad_update,
    check_asr_update,
    filter_sensitive_info,
)
from typing import Dict, Any
from collections import deque
from core.utils.modules_initialize import (
    initialize_modules,
    initialize_tts,
    initialize_asr,
)
from core.handle.reportHandle import report
from core.providers.tts.default import DefaultTTS
from concurrent.futures import ThreadPoolExecutor
from core.utils.dialogue import Message, Dialogue
from core.providers.asr.dto.dto import InterfaceType
from core.handle.textHandle import handleTextMessage
from core.providers.tools.unified_tool_handler import UnifiedToolHandler
from plugins.loadplugins import auto_import_modules
from plugins.register import Action
from core.auth import AuthenticationError
from core.providers.tts.dto.dto import ContentType, TTSMessageDTO, SentenceType
from config.logger import setup_logging, build_module_string, create_connection_logger
from core.utils.prompt_manager import PromptManager
from core.utils.voiceprint_provider import VoiceprintProvider
from core.utils import textUtils

TAG = __name__

auto_import_modules("plugins.tools")


class TTSException(RuntimeError):
    pass


class ConnectionHandler:
    def __init__(
        self,
        config: Dict[str, Any],
        _vad,
        _asr,
        _llm,
        _memory,
        _intent,
        server=None,
    ):
        self.common_config = config
        self.config = copy.deepcopy(config)
        self.session_id = str(uuid.uuid4())
        self.logger = setup_logging()
        self.server = server  # 保存server实例的引用

        self.websocket = None
        self.headers = None
        self.device_id = None
        self.client_ip = None
        self.prompt = None
        self.welcome_msg = None
        self.max_output_size = 0
        self.chat_history_conf = 0
        self.audio_format = "opus"

        # 客户端状态相关
        self.client_abort = False
        self.client_is_speaking = False
        self.client_listen_mode = "auto"

        # 线程任务相关
        self.loop = asyncio.get_event_loop()
        self.stop_event = threading.Event()
        self.executor = ThreadPoolExecutor(max_workers=5)

        # 添加上报线程池（本地配置模式下已禁用）
        self.report_queue = queue.Queue()
        self.report_thread = None

        # 依赖的组件
        self.vad = None
        self.asr = None
        self.tts = None
        self._asr = _asr
        self._vad = _vad
        self.llm = _llm
        self.memory = _memory
        self.intent = _intent

        # 为每个连接单独管理声纹识别
        self.voiceprint_provider = None

        # vad相关变量
        self.client_audio_buffer = bytearray()
        self.client_have_voice = False
        self.client_voice_window = deque(maxlen=5)
        self.last_activity_time = 0.0  # 统一的活动时间戳（毫秒）
        self.client_voice_stop = False
        self.last_is_voice = False

        # asr相关变量
        # 因为实际部署时可能会用到公共的本地ASR，不能把变量暴露给公共ASR
        # 所以涉及到ASR的变量，需要在这里定义，属于connection的私有变量
        self.asr_audio = []
        self.asr_audio_queue = queue.Queue()

        # llm相关变量
        self.llm_finish_task = True
        self.dialogue = Dialogue()

        # tts相关变量
        self.sentence_id = None
        # 处理TTS响应没有文本返回
        self.tts_MessageText = ""

        # iot相关变量
        self.iot_descriptors = {}
        self.func_handler = None

        self.cmd_exit = self.config["exit_commands"]

        # 是否在聊天结束后关闭连接
        self.close_after_chat = False
        self.load_function_plugin = False
        self.intent_type = "nointent"

        self.timeout_seconds = (
            int(self.config.get("close_connection_no_voice_time", 120)) + 60
        )  # 在原来第一道关闭的基础上加60秒，进行二道关闭
        self.timeout_task = None

        # {"mcp":true} 表示启用MCP功能
        self.features = None

        # 标记连接是否来自MQTT
        self.conn_from_mqtt_gateway = False

        # 初始化提示词管理器
        self.prompt_manager = PromptManager(config, self.logger)

    async def handle_connection(self, ws):
        try:
            # 获取并验证headers
            self.headers = dict(ws.request.headers)
            real_ip = self.headers.get("x-real-ip") or self.headers.get(
                "x-forwarded-for"
            )
            if real_ip:
                self.client_ip = real_ip.split(",")[0].strip()
            else:
                self.client_ip = ws.remote_address[0]
            self.logger.bind(tag=TAG).info(
                f"{self.client_ip} conn - Headers: {self.headers}"
            )

            self.device_id = self.headers.get("device-id", None)

            # 认证通过,继续处理
            self.websocket = ws

            # 检查是否来自MQTT连接
            request_path = ws.request.path
            self.conn_from_mqtt_gateway = request_path.endswith("?from=mqtt_gateway")
            if self.conn_from_mqtt_gateway:
                self.logger.bind(tag=TAG).info("连接来自:MQTT网关")

            # 初始化活动时间戳
            self.last_activity_time = time.time() * 1000

            # 启动超时检查任务
            self.timeout_task = asyncio.create_task(self._check_timeout())

            self.welcome_msg = self.config["xiaozhi"]
            self.welcome_msg["session_id"] = self.session_id

            # 获取差异化配置
            self._initialize_private_config()
            # 异步初始化
            self.executor.submit(self._initialize_components)

            try:
                async for message in self.websocket:
                    await self._route_message(message)
            except websockets.exceptions.ConnectionClosed:
                self.logger.bind(tag=TAG).info("客户端断开连接")

        except AuthenticationError as e:
            self.logger.bind(tag=TAG).error(f"Authentication failed: {str(e)}")
            return
        except Exception as e:
            stack_trace = traceback.format_exc()
            self.logger.bind(tag=TAG).error(f"Connection error: {str(e)}-{stack_trace}")
            return
        finally:
            try:
                await self._save_and_close(ws)
            except Exception as final_error:
                self.logger.bind(tag=TAG).error(f"最终清理时出错: {final_error}")
                # 确保即使保存记忆失败，也要关闭连接
                try:
                    await self.close(ws)
                except Exception as close_error:
                    self.logger.bind(tag=TAG).error(
                        f"强制关闭连接时出错: {close_error}"
                    )

    async def _save_and_close(self, ws):
        """保存记忆并关闭连接"""
        try:
            if self.memory:
                # 使用线程池异步保存记忆
                def save_memory_task():
                    try:
                        # 创建新事件循环（避免与主循环冲突）
                        loop = asyncio.new_event_loop()
                        asyncio.set_event_loop(loop)
                        loop.run_until_complete(
                            self.memory.save_memory(self.dialogue.dialogue)
                        )
                    except Exception as e:
                        self.logger.bind(tag=TAG).error(f"保存记忆失败: {e}")
                    finally:
                        try:
                            loop.close()
                        except Exception:
                            pass

                # 启动线程保存记忆，不等待完成
                threading.Thread(target=save_memory_task, daemon=True).start()
        except Exception as e:
            self.logger.bind(tag=TAG).error(f"保存记忆失败: {e}")
        finally:
            # 立即关闭连接，不等待记忆保存完成
            try:
                await self.close(ws)
            except Exception as close_error:
                self.logger.bind(tag=TAG).error(
                    f"保存记忆后关闭连接失败: {close_error}"
                )

    async def _route_message(self, message):
        """消息路由"""
        if isinstance(message, str):
            await handleTextMessage(self, message)
        elif isinstance(message, bytes):
            if self.vad is None or self.asr is None:
                return

            # 处理来自MQTT网关的音频包
            if self.conn_from_mqtt_gateway and len(message) >= 16:
                handled = await self._process_mqtt_audio_message(message)
                if handled:
                    return

            # 不需要头部处理或没有头部时，直接处理原始消息
            self.asr_audio_queue.put(message)

    async def _process_mqtt_audio_message(self, message):
        """
        处理来自MQTT网关的音频消息，解析16字节头部并提取音频数据

        Args:
            message: 包含头部的音频消息

        Returns:
            bool: 是否成功处理了消息
        """
        try:
            # 提取头部信息
            timestamp = int.from_bytes(message[8:12], "big")
            audio_length = int.from_bytes(message[12:16], "big")

            # 提取音频数据
            if audio_length > 0 and len(message) >= 16 + audio_length:
                # 有指定长度，提取精确的音频数据
                audio_data = message[16 : 16 + audio_length]
                # 基于时间戳进行排序处理
                self._process_websocket_audio(audio_data, timestamp)
                return True
            elif len(message) > 16:
                # 没有指定长度或长度无效，去掉头部后处理剩余数据
                audio_data = message[16:]
                self.asr_audio_queue.put(audio_data)
                return True
        except Exception as e:
            self.logger.bind(tag=TAG).error(f"解析WebSocket音频包失败: {e}")

        # 处理失败，返回False表示需要继续处理
        return False

    def _process_websocket_audio(self, audio_data, timestamp):
        """处理WebSocket格式的音频包"""
        # 初始化时间戳序列管理
        if not hasattr(self, "audio_timestamp_buffer"):
            self.audio_timestamp_buffer = {}
            self.last_processed_timestamp = 0
            self.max_timestamp_buffer_size = 20

        # 如果时间戳是递增的，直接处理
        if timestamp >= self.last_processed_timestamp:
            self.asr_audio_queue.put(audio_data)
            self.last_processed_timestamp = timestamp

            # 处理缓冲区中的后续包
            processed_any = True
            while processed_any:
                processed_any = False
                for ts in sorted(self.audio_timestamp_buffer.keys()):
                    if ts > self.last_processed_timestamp:
                        buffered_audio = self.audio_timestamp_buffer.pop(ts)
                        self.asr_audio_queue.put(buffered_audio)
                        self.last_processed_timestamp = ts
                        processed_any = True
                        break
        else:
            # 乱序包，暂存
            if len(self.audio_timestamp_buffer) < self.max_timestamp_buffer_size:
                self.audio_timestamp_buffer[timestamp] = audio_data
            else:
                self.asr_audio_queue.put(audio_data)

    async def handle_restart(self, message):
        """处理服务器重启请求"""
        try:

            self.logger.bind(tag=TAG).info("收到服务器重启指令，准备执行...")

            # 发送确认响应
            await self.websocket.send(
                json.dumps(
                    {
                        "type": "server",
                        "status": "success",
                        "message": "服务器重启中...",
                        "content": {"action": "restart"},
                    }
                )
            )

            # 异步执行重启操作
            def restart_server():
                """实际执行重启的方法"""
                time.sleep(1)
                self.logger.bind(tag=TAG).info("执行服务器重启...")
                subprocess.Popen(
                    [sys.executable, "app.py"],
                    stdin=sys.stdin,
                    stdout=sys.stdout,
                    stderr=sys.stderr,
                    start_new_session=True,
                )
                os._exit(0)

            # 使用线程执行重启避免阻塞事件循环
            threading.Thread(target=restart_server, daemon=True).start()

        except Exception as e:
            self.logger.bind(tag=TAG).error(f"重启失败: {str(e)}")
            await self.websocket.send(
                json.dumps(
                    {
                        "type": "server",
                        "status": "error",
                        "message": f"Restart failed: {str(e)}",
                        "content": {"action": "restart"},
                    }
                )
            )

    def _initialize_components(self):
        try:
            self.selected_module_str = build_module_string(
                self.config.get("selected_module", {})
            )
            self.logger = create_connection_logger(self.selected_module_str)

            """初始化组件"""
            if self.config.get("prompt") is not None:
                user_prompt = self.config["prompt"]
                # 使用快速提示词进行初始化
                prompt = self.prompt_manager.get_quick_prompt(user_prompt)
                self.change_system_prompt(prompt)
                self.logger.bind(tag=TAG).info(
                    f"快速初始化组件: prompt成功 {prompt[:50]}..."
                )

            """初始化本地组件"""
            if self.vad is None:
                self.vad = self._vad
            if self.asr is None:
                self.asr = self._initialize_asr()

            # 初始化声纹识别
            self._initialize_voiceprint()

            # 打开语音识别通道
            asyncio.run_coroutine_threadsafe(
                self.asr.open_audio_channels(self), self.loop
            )
            if self.tts is None:
                self.tts = self._initialize_tts()
            # 打开语音合成通道
            asyncio.run_coroutine_threadsafe(
                self.tts.open_audio_channels(self), self.loop
            )

            """加载记忆"""
            self._initialize_memory()
            """加载意图识别"""
            self._initialize_intent()
            """初始化上报线程"""
            self._init_report_threads()
            """更新系统提示词"""
            self._init_prompt_enhancement()

        except Exception as e:
            self.logger.bind(tag=TAG).error(f"实例化组件失败: {e}")

    def _init_prompt_enhancement(self):
        # 更新上下文信息
        self.prompt_manager.update_context_info(self, self.client_ip)
        enhanced_prompt = self.prompt_manager.build_enhanced_prompt(
            self.config["prompt"], self.device_id, self.client_ip
        )
        if enhanced_prompt:
            self.change_system_prompt(enhanced_prompt)
            self.logger.bind(tag=TAG).info("系统提示词已增强更新")

    def _init_report_threads(self):
        """初始化ASR和TTS上报线程（本地配置模式下已禁用）"""
        # 本地配置模式下不再启用上报功能
        return

    def _initialize_tts(self):
        """初始化TTS"""
        tts = initialize_tts(self.config)

        if tts is None:
            tts = DefaultTTS(self.config, delete_audio_file=True)

        return tts

    def _initialize_asr(self):
        """初始化ASR"""
        if self._asr.interface_type == InterfaceType.LOCAL:
            # 如果公共ASR是本地服务，则直接返回
            # 因为本地一个实例ASR，可以被多个连接共享
            asr = self._asr
        else:
            # 如果公共ASR是远程服务，则初始化一个新实例
            # 因为远程ASR，涉及到websocket连接和接收线程，需要每个连接一个实例
            asr = initialize_asr(self.config)

        return asr

    def _initialize_voiceprint(self):
        """为当前连接初始化声纹识别"""
        try:
            voiceprint_config = self.config.get("voiceprint", {})
            if voiceprint_config:
                voiceprint_provider = VoiceprintProvider(voiceprint_config)
                if voiceprint_provider is not None and voiceprint_provider.enabled:
                    self.voiceprint_provider = voiceprint_provider
                    self.logger.bind(tag=TAG).info("声纹识别功能已在连接时动态启用")
                else:
                    self.logger.bind(tag=TAG).warning("声纹识别功能启用但配置不完整")
            else:
                self.logger.bind(tag=TAG).info("声纹识别功能未启用")
        except Exception as e:
            self.logger.bind(tag=TAG).warning(f"声纹识别初始化失败: {str(e)}")

    def _initialize_private_config(self):
        """私有配置初始化（已移除API获取功能，直接返回）"""
        return

    def _initialize_memory(self):
        if self.memory is None:
            return
        """初始化记忆模块"""
        self.memory.init_memory(
            role_id=self.device_id,
            llm=self.llm,
            summary_memory=self.config.get("summaryMemory", None),
            save_to_file=True,  # 本地配置模式下始终保存到文件
        )

        # 获取记忆总结配置
        memory_config = self.config["Memory"]
        memory_type = self.config["Memory"][self.config["selected_module"]["Memory"]][
            "type"
        ]
        # 如果使用 nomen，直接返回
        if memory_type == "nomem":
            return
        # 使用 mem_local_short 模式
        elif memory_type == "mem_local_short":
            memory_llm_name = memory_config[self.config["selected_module"]["Memory"]][
                "llm"
            ]
            if memory_llm_name and memory_llm_name in self.config["LLM"]:
                # 如果配置了专用LLM，则创建独立的LLM实例
                from core.utils import llm as llm_utils

                memory_llm_config = self.config["LLM"][memory_llm_name]
                memory_llm_type = memory_llm_config.get("type", memory_llm_name)
                memory_llm = llm_utils.create_instance(
                    memory_llm_type, memory_llm_config
                )
                self.logger.bind(tag=TAG).info(
                    f"为记忆总结创建了专用LLM: {memory_llm_name}, 类型: {memory_llm_type}"
                )
                self.memory.set_llm(memory_llm)
            else:
                # 否则使用主LLM
                self.memory.set_llm(self.llm)
                self.logger.bind(tag=TAG).info("使用主LLM作为意图识别模型")

    def _initialize_intent(self):
        if self.intent is None:
            return
        self.intent_type = self.config["Intent"][
            self.config["selected_module"]["Intent"]
        ]["type"]
        if self.intent_type == "intent_llm":
            self.load_function_plugin = True
        """初始化意图识别模块"""
        # 获取意图识别配置
        intent_config = self.config["Intent"]
        intent_type = self.config["Intent"][self.config["selected_module"]["Intent"]][
            "type"
        ]

        # 如果使用 nointent，直接返回
        if intent_type == "nointent":
            return
        # 使用 intent_llm 模式
        elif intent_type == "intent_llm":
            intent_config_item = intent_config[self.config["selected_module"]["Intent"]]
            intent_llm_name = intent_config_item.get("llm")

            if intent_llm_name and intent_llm_name in self.config.get("LLM", {}):
                from core.utils import llm as llm_utils

                intent_llm_config = self.config["LLM"][intent_llm_name]
                intent_llm_type = intent_llm_config.get("type", intent_llm_name)
                intent_llm = llm_utils.create_instance(
                    intent_llm_type,
                    intent_llm_config
                )
                self.logger.bind(tag=TAG).info(
                    f"为意图识别创建了专用LLM: {intent_llm_name}, 类型: {intent_llm_type}"
                )
                self.intent.set_llm(intent_llm)
            else:
                # 当未配置专用LLM或配置无效时，回退到主LLM
                if intent_llm_name:
                    self.logger.bind(tag=TAG).warning(
                        f"意图识别模型 '{intent_llm_name}' 未找到或未配置，回退使用主LLM"
                    )
                self.intent.set_llm(self.llm)
                self.logger.bind(tag=TAG).info("使用主LLM作为意图识别模型")

        """加载统一工具处理器"""
        self.func_handler = UnifiedToolHandler(self)

        # 异步初始化工具处理器
        if hasattr(self, "loop") and self.loop:
            asyncio.run_coroutine_threadsafe(self.func_handler._initialize(), self.loop)

    def change_system_prompt(self, prompt):
        self.prompt = prompt
        # 更新系统prompt至上下文
        self.dialogue.update_system_message(self.prompt)

    def chat(self, query, depth=0):
        self.logger.bind(tag=TAG).info(f"大模型收到用户消息: {query}")
        self.llm_finish_task = False

        # 为最顶层时新建会话ID和发送FIRST请求
        if depth == 0:
            self.sentence_id = str(uuid.uuid4().hex)
            self.dialogue.put(Message(role="user", content=query))
            self.tts.tts_text_queue.put(
                TTSMessageDTO(
                    sentence_id=self.sentence_id,
                    sentence_type=SentenceType.FIRST,
                    content_type=ContentType.ACTION,
                )
            )

        response_message = []

        try:
            # 使用带记忆的对话
            memory_str = None
            if self.memory is not None:
                self.logger.bind(tag=TAG).debug("开始查询记忆...")
                future = asyncio.run_coroutine_threadsafe(
                    self.memory.query_memory(query), self.loop
                )
                memory_str = future.result()
                self.logger.bind(tag=TAG).debug(f"记忆查询完成: {memory_str[:50] if memory_str else 'None'}...")

            # 获取对话历史
            dialogue = self.dialogue.get_llm_dialogue_with_memory(
                memory_str, self.config.get("voiceprint", {})
            )
            self.logger.bind(tag=TAG).info(f"准备调用LLM，对话历史长度: {len(dialogue)}")
            import sys
            print(f"[{TAG}] 准备调用LLM，对话历史长度: {len(dialogue)}", flush=True)
            
            # 检查系统提示词中是否包含路由规则
            if dialogue and len(dialogue) > 0 and dialogue[0].get("role") == "system":
                system_prompt = dialogue[0].get("content", "")
                if "【路由：chat】" in system_prompt or "【路由：agent】" in system_prompt or "<routing_rule>" in system_prompt:
                    self.logger.bind(tag=TAG).info("✓ 系统提示词中包含路由规则")
                    # 输出路由规则部分（用于调试）
                    if "<routing_rule>" in system_prompt:
                        routing_rule_start = system_prompt.find("<routing_rule>")
                        routing_rule_end = system_prompt.find("</routing_rule>")
                        if routing_rule_start != -1 and routing_rule_end != -1:
                            routing_rule_content = system_prompt[routing_rule_start:routing_rule_end+14]
                            self.logger.bind(tag=TAG).debug(f"路由规则内容: {routing_rule_content[:200]}...")
                else:
                    self.logger.bind(tag=TAG).warning("⚠️ 系统提示词中未找到路由规则！")
                    # 输出系统提示词的前500个字符用于调试
                    self.logger.bind(tag=TAG).debug(f"系统提示词前500字符: {system_prompt[:500]}")
            
            # 调用LLM API（这里可能会阻塞，等待API响应）
            model_name = getattr(self.llm, 'model_name', 'unknown')
            self.logger.bind(tag=TAG).info(f"开始调用LLM API: model={model_name}, session_id={self.session_id}")
            print(f"[{TAG}] 开始调用LLM API: model={model_name}, session_id={self.session_id}", flush=True)
            
            try:
                llm_responses = self.llm.response(
                    self.session_id,
                    dialogue,
                )
                
                self.logger.bind(tag=TAG).info(f"LLM API调用返回，生成器类型: {type(llm_responses)}")
                print(f"[{TAG}] LLM API调用返回，生成器类型: {type(llm_responses)}", flush=True)
            except Exception as llm_error:
                self.logger.bind(tag=TAG).error(f"LLM API调用异常: {llm_error}", exc_info=True)
                print(f"[{TAG}] LLM API调用异常: {llm_error}", flush=True)
                raise
        except Exception as e:
            self.logger.bind(tag=TAG).error(
                f"LLM 处理出错 {query}: {e}",
                exc_info=True
            )
            import sys
            sys.stdout.flush()  # 强制刷新输出
            return None

        # 获取路由标记配置（默认开启）
        routing_marker_enabled = self.config.get("routing_marker_enabled", True)
        
        # 处理流式响应
        self.client_abort = False
        emotion_flag = True
        response_message = []  # 收集完整响应
        
        # 添加日志，记录开始处理LLM响应
        self.logger.bind(tag=TAG).info(f"开始处理LLM流式响应，路由标记启用: {routing_marker_enabled}")
        import sys
        print(f"[{TAG}] 开始处理LLM流式响应，路由标记启用: {routing_marker_enabled}", flush=True)
        
        # 检查生成器是否为空
        if llm_responses is None:
            self.logger.bind(tag=TAG).error("LLM响应生成器为None，无法处理")
            print(f"[{TAG}] LLM响应生成器为None，无法处理", flush=True)
            return None
        
        self.logger.bind(tag=TAG).info(f"LLM响应生成器已创建，类型: {type(llm_responses)}")
        print(f"[{TAG}] LLM响应生成器已创建，类型: {type(llm_responses)}", flush=True)
        self.logger.bind(tag=TAG).info("准备开始迭代LLM响应生成器...")
        print(f"[{TAG}] 准备开始迭代LLM响应生成器...", flush=True)
        
        try:
            # 如果路由标记未启用，直接发送所有内容到TTS
            if not routing_marker_enabled:
                response_count = 0
                self.logger.bind(tag=TAG).info("开始迭代LLM响应生成器（路由标记未启用）")
                print(f"[{TAG}] 开始迭代LLM响应生成器（路由标记未启用）", flush=True)
                try:
                    for response in llm_responses:
                        print(f"[{TAG}] 收到响应片段: {response[:50] if response else 'None'}...", flush=True)
                        if self.client_abort:
                            self.logger.bind(tag=TAG).info("客户端中止，停止处理LLM响应")
                            break
                        content = response
                        if content is not None and len(content) > 0:
                            response_count += 1
                            response_message.append(content)
                            # 直接发送内容到TTS
                            self.tts.tts_text_queue.put(
                                TTSMessageDTO(
                                    sentence_id=self.sentence_id,
                                    sentence_type=SentenceType.MIDDLE,
                                    content_type=ContentType.TEXT,
                                    content_detail=content,
                                )
                            )
                            # 在llm回复中获取情绪表情，一轮对话只在开头获取一次
                            if emotion_flag and content.strip():
                                asyncio.run_coroutine_threadsafe(
                                    textUtils.get_emotion(self, content),
                                    self.loop,
                                )
                                emotion_flag = False
                    
                    self.logger.bind(tag=TAG).info(f"LLM响应处理完成，收到 {response_count} 个响应片段")
                except Exception as e:
                    self.logger.bind(tag=TAG).error(
                        f"迭代LLM响应生成器时出错: {e}",
                        exc_info=True
                    )
                
                # 存储对话内容
                if len(response_message) > 0:
                    text_buff = "".join(response_message)
                    self.tts_MessageText = text_buff
                    self.dialogue.put(Message(role="assistant", content=text_buff))
                    self.logger.bind(tag=TAG).info(f"对话内容已存储，长度: {len(text_buff)}")
                else:
                    self.logger.bind(tag=TAG).warning("LLM响应为空，未收到任何内容")
            else:
                # 路由标记已启用，处理路由标记
                routing_type = None  # 路由类型：chat 或 agent
                routing_marker = None  # 路由标记
                content_after_routing_started = False  # 是否已开始发送路由标记后的内容
                last_sent_position = 0  # 上次发送到TTS的内容位置
                response_count = 0
                
                # 【重要】如果depth > 0，说明这是B模型的回调，强制使用【路由：chat】，不检测路由标记
                if depth > 0:
                    self.logger.bind(tag=TAG).info(f"B模型回调（depth={depth}），跳过路由标记检测，直接发送所有内容")
                    print(f"[{TAG}] B模型回调（depth={depth}），跳过路由标记检测，直接发送所有内容", flush=True)
                    routing_type = "chat"  # 强制使用chat路由
                    # 直接发送所有内容，不检测路由标记
                    try:
                        for response in llm_responses:
                            print(f"[{TAG}] 收到响应片段: {response[:50] if response else 'None'}...", flush=True)
                            if self.client_abort:
                                self.logger.bind(tag=TAG).info("客户端中止，停止处理LLM响应")
                                break
                            
                            content = response
                            if content is not None and len(content) > 0:
                                response_count += 1
                                response_message.append(content)
                        
                        self.logger.bind(tag=TAG).info(f"B模型回调：LLM响应处理完成，收到 {response_count} 个响应片段")
                        
                        # 处理完整响应，去除路由标记
                        if len(response_message) > 0:
                            text_buff = "".join(response_message)
                            
                            # 去除可能的路由标记
                            if text_buff.startswith("【路由：chat】"):
                                text_buff = text_buff[len("【路由：chat】"):].lstrip()
                                self.logger.bind(tag=TAG).info("B模型回调：去除【路由：chat】标记")
                            elif text_buff.startswith("【路由：agent】"):
                                text_buff = text_buff[len("【路由：agent】"):].lstrip()
                                self.logger.bind(tag=TAG).warning(f"⚠️ B模型回调：去除【路由：agent】标记（不应该出现）。完整响应前200字符: {text_buff[:200]}")
                            else:
                                text_buff = text_buff.lstrip()
                            
                            # 发送完整内容到TTS（去除路由标记后）
                            if text_buff:
                                self.tts.tts_text_queue.put(
                                    TTSMessageDTO(
                                        sentence_id=self.sentence_id,
                                        sentence_type=SentenceType.MIDDLE,
                                        content_type=ContentType.TEXT,
                                        content_detail=text_buff,
                                    )
                                )
                                
                                # 在llm回复中获取情绪表情，一轮对话只在开头获取一次
                                if emotion_flag and text_buff.strip():
                                    asyncio.run_coroutine_threadsafe(
                                        textUtils.get_emotion(self, text_buff[:100]),
                                        self.loop,
                                    )
                                    emotion_flag = False
                                
                                # 更新tts_MessageText和对话历史
                                self.tts_MessageText = text_buff
                                self.dialogue.put(Message(role="assistant", content=text_buff))
                                self.logger.bind(tag=TAG).info(f"✓ B模型回调：已发送回复给用户，内容长度: {len(text_buff)}")
                            else:
                                self.logger.bind(tag=TAG).warning("B模型回调：去除路由标记后内容为空")
                        else:
                            self.logger.bind(tag=TAG).warning("B模型回调：LLM响应为空")
                    except Exception as e:
                        self.logger.bind(tag=TAG).error(
                            f"B模型回调：迭代LLM响应生成器时出错: {e}",
                            exc_info=True
                        )
                else:
                    # depth == 0，正常处理路由标记
                    self.logger.bind(tag=TAG).info("开始迭代LLM响应生成器（路由标记已启用）")
                    print(f"[{TAG}] 开始迭代LLM响应生成器（路由标记已启用）", flush=True)
                    try:
                        for response in llm_responses:
                            print(f"[{TAG}] 收到响应片段: {response[:50] if response else 'None'}...", flush=True)
                            if self.client_abort:
                                self.logger.bind(tag=TAG).info("客户端中止，停止处理LLM响应")
                                break
                            
                            content = response

                            if content is not None and len(content) > 0:
                                response_count += 1
                                response_message.append(content)
                                full_response_so_far = "".join(response_message)
                                
                                # 检查是否包含路由标记（实时检测）
                                if routing_type is None:
                                    if full_response_so_far.startswith("【路由：chat】"):
                                        routing_type = "chat"
                                        routing_marker = "【路由：chat】"
                                        self.logger.bind(tag=TAG).info("检测到【路由：chat】标记")
                                    elif full_response_so_far.startswith("【路由：agent】"):
                                        routing_type = "agent"
                                        routing_marker = "【路由：agent】"
                                        self.logger.bind(tag=TAG).info("检测到【路由：agent】标记")
                                
                                # 如果已检测到路由标记，只发送路由标记后的内容
                                if routing_type and routing_marker:
                                    routing_marker_len = len(routing_marker)
                                    # 计算路由标记后的内容位置
                                    content_start_pos = routing_marker_len
                                    
                                    # 如果已经开始了，只发送新增的部分
                                    if content_after_routing_started:
                                        # 计算当前应该发送的内容
                                        current_content = full_response_so_far[content_start_pos:]
                                        if len(current_content) > last_sent_position:
                                            # 发送新增的内容
                                            new_content = current_content[last_sent_position:]
                                            if new_content:
                                                self.tts.tts_text_queue.put(
                                                    TTSMessageDTO(
                                                        sentence_id=self.sentence_id,
                                                        sentence_type=SentenceType.MIDDLE,
                                                        content_type=ContentType.TEXT,
                                                        content_detail=new_content,
                                                    )
                                                )
                                                last_sent_position = len(current_content)
                                    else:
                                        # 第一次检测到路由标记，发送路由标记后的所有内容
                                        content_after_routing = full_response_so_far[content_start_pos:]
                                        if content_after_routing:
                                            self.tts.tts_text_queue.put(
                                                TTSMessageDTO(
                                                    sentence_id=self.sentence_id,
                                                    sentence_type=SentenceType.MIDDLE,
                                                    content_type=ContentType.TEXT,
                                                    content_detail=content_after_routing,
                                                )
                                            )
                                            content_after_routing_started = True
                                            last_sent_position = len(content_after_routing)
                                            
                                            # 在llm回复中获取情绪表情（使用路由标记后的内容）
                                            if emotion_flag and content_after_routing.strip():
                                                asyncio.run_coroutine_threadsafe(
                                                    textUtils.get_emotion(self, content_after_routing[:100]),
                                                    self.loop,
                                                )
                                                emotion_flag = False
                                elif not routing_type:
                                    # 还没有检测到路由标记，暂时不发送（等待检测到路由标记）
                                    # 如果响应很长还没有检测到，可能是没有路由标记
                                    # 注意：这里不立即发送，等完整响应收集后再处理
                                    # 在llm回复中获取情绪表情（第一次）
                                    if emotion_flag and content.strip():
                                        asyncio.run_coroutine_threadsafe(
                                            textUtils.get_emotion(self, content),
                                            self.loop,
                                        )
                                        emotion_flag = False
                    except Exception as e:
                        self.logger.bind(tag=TAG).error(
                            f"迭代LLM响应生成器时出错: {e}",
                            exc_info=True
                        )
                        # 如果迭代出错，尝试使用已收到的响应
                        if len(response_message) > 0:
                            self.logger.bind(tag=TAG).info(f"使用已收到的 {len(response_message)} 个响应片段")
                
                self.logger.bind(tag=TAG).info(f"LLM响应处理完成，收到 {response_count} 个响应片段，路由类型: {routing_type}")

                # 处理路由标记（最终处理）- 只有depth == 0时才需要，depth > 0已经在上面处理了
                if depth == 0 and len(response_message) > 0:
                    text_buff = "".join(response_message)
                    
                    # 如果没有检测到路由标记，检查完整响应
                    if routing_type is None:
                        # 记录完整响应的前100个字符用于调试
                        self.logger.bind(tag=TAG).info(f"完整响应前100字符: {text_buff[:100]}")
                        # 检查完整响应是否以路由标记开头
                        if text_buff.startswith("【路由：chat】"):
                            routing_type = "chat"
                            text_buff = text_buff[len("【路由：chat】"):].lstrip()
                            self.logger.bind(tag=TAG).info("检测到【路由：chat】标记（完整响应检查）")
                        elif text_buff.startswith("【路由：agent】"):
                            routing_type = "agent"
                            text_buff = text_buff[len("【路由：agent】"):].lstrip()
                            self.logger.bind(tag=TAG).info("检测到【路由：agent】标记（完整响应检查）")
                        else:
                            # 没有路由标记，默认当作【路由：chat】
                            routing_type = "chat"
                            text_buff = text_buff.lstrip()
                            self.logger.bind(tag=TAG).warning(f"⚠️ LLM未返回路由标记，默认使用【路由：chat】。完整响应前200字符: {text_buff[:200]}")
                    else:
                        # 已经检测到路由标记，提取路由标记后的内容
                        if routing_marker:
                            routing_marker_len = len(routing_marker)
                            text_buff = text_buff[routing_marker_len:].lstrip()
                        else:
                            # 如果路由标记为空（默认chat），直接使用text_buff
                            text_buff = text_buff.lstrip()
                    
                    # 如果还没有发送内容到TTS（可能没有检测到路由标记，或者路由标记在最后）
                    if not content_after_routing_started and text_buff:
                        # 发送完整内容（已去除路由标记）
                        self.tts.tts_text_queue.put(
                            TTSMessageDTO(
                                sentence_id=self.sentence_id,
                                sentence_type=SentenceType.MIDDLE,
                                content_type=ContentType.TEXT,
                                content_detail=text_buff,
                            )
                        )
                    
                    # 更新tts_MessageText（去除路由标记后的内容）
                    if text_buff and len(text_buff.strip()) > 0:
                        self.tts_MessageText = text_buff
                        # 存储对话内容（存储去除路由标记后的内容）
                        self.dialogue.put(Message(role="assistant", content=text_buff))
                    
                    # 如果是【路由：agent】，调用query_database_with_b_model
                    if routing_type == "agent" and depth == 0:
                        self.logger.bind(tag=TAG).info(f"检测到【路由：agent】，调用query_database_with_b_model处理问题: {query}")
                        try:
                            # 导入query_database_with_b_model函数
                            from plugins.tools.query_database_with_b_model import query_database_with_b_model
                            
                            # 调用query_database_with_b_model
                            result = query_database_with_b_model(self, query)
                            
                            # query_database_with_b_model会返回ActionResponse
                            # 如果是REQLLM类型，表示需要A模型继续处理
                            # 但我们已经有了等待提示语（text_buff），所以直接使用text_buff
                            if result and hasattr(result, 'action') and result.action == Action.REQLLM:
                                self.logger.bind(tag=TAG).info(f"query_database_with_b_model已启动异步查询，等待提示语: {text_buff[:50]}...")
                                # query_database_with_b_model会异步处理，我们使用text_buff作为等待提示语
                                # text_buff已经发送到TTS了
                        except Exception as e:
                            self.logger.bind(tag=TAG).error(f"调用query_database_with_b_model失败: {e}", exc_info=True)
                            # 如果调用失败，继续使用text_buff
                elif depth == 0:
                    self.logger.bind(tag=TAG).warning("LLM响应为空，未收到任何内容（路由标记模式）")
        except Exception as e:
            self.logger.bind(tag=TAG).error(
                f"处理LLM流式响应时出错: {e}",
                exc_info=True
            )
            # 如果处理失败，发送错误提示
            error_message = "抱歉，处理您的请求时出现了错误，请稍后再试。"
            if len(response_message) > 0:
                # 如果有部分响应，至少保存已收到的内容
                text_buff = "".join(response_message)
                if text_buff.strip():
                    self.tts_MessageText = text_buff
                    self.dialogue.put(Message(role="assistant", content=text_buff))
        if depth == 0:
            self.tts.tts_text_queue.put(
                TTSMessageDTO(
                    sentence_id=self.sentence_id,
                    sentence_type=SentenceType.LAST,
                    content_type=ContentType.ACTION,
                )
            )
        self.llm_finish_task = True
        # 使用lambda延迟计算，只有在DEBUG级别时才执行get_llm_dialogue()
        self.logger.bind(tag=TAG).debug(
            lambda: json.dumps(
                self.dialogue.get_llm_dialogue(), indent=4, ensure_ascii=False
            )
        )

        return True

    def _report_worker(self):
        """聊天记录上报工作线程"""
        while not self.stop_event.is_set():
            try:
                # 从队列获取数据，设置超时以便定期检查停止事件
                item = self.report_queue.get(timeout=1)
                if item is None:  # 检测毒丸对象
                    break
                try:
                    # 检查线程池状态
                    if self.executor is None:
                        continue
                    # 提交任务到线程池
                    self.executor.submit(self._process_report, *item)
                except Exception as e:
                    self.logger.bind(tag=TAG).error(f"聊天记录上报线程异常: {e}")
            except queue.Empty:
                continue
            except Exception as e:
                self.logger.bind(tag=TAG).error(f"聊天记录上报工作线程异常: {e}")

        self.logger.bind(tag=TAG).info("聊天记录上报线程已退出")

    def _process_report(self, type, text, audio_data, report_time):
        """处理上报任务"""
        try:
            # 执行上报（传入二进制数据）
            report(self, type, text, audio_data, report_time)
        except Exception as e:
            self.logger.bind(tag=TAG).error(f"上报处理异常: {e}")
        finally:
            # 标记任务完成
            self.report_queue.task_done()

    def clearSpeakStatus(self):
        self.client_is_speaking = False
        self.logger.bind(tag=TAG).debug(f"清除服务端讲话状态")

    async def close(self, ws=None):
        """资源清理方法"""
        try:
            # 清理音频缓冲区
            if hasattr(self, "audio_buffer"):
                self.audio_buffer.clear()

            # 取消超时任务
            if self.timeout_task and not self.timeout_task.done():
                self.timeout_task.cancel()
                try:
                    await self.timeout_task
                except asyncio.CancelledError:
                    pass
                self.timeout_task = None

            # 清理工具处理器资源
            if hasattr(self, "func_handler") and self.func_handler:
                try:
                    await self.func_handler.cleanup()
                except Exception as cleanup_error:
                    self.logger.bind(tag=TAG).error(
                        f"清理工具处理器时出错: {cleanup_error}"
                    )
            
            # 清理B模型相关资源
            try:
                from plugins.tools.query_database_with_b_model import cleanup_connection
                cleanup_connection(self)
            except Exception as b_model_cleanup_error:
                self.logger.bind(tag=TAG).error(
                    f"清理B模型资源时出错: {b_model_cleanup_error}"
                )

            # 触发停止事件
            if self.stop_event:
                self.stop_event.set()

            # 清空任务队列
            self.clear_queues()

            # 关闭WebSocket连接
            try:
                if ws:
                    # 安全地检查WebSocket状态并关闭
                    try:
                        if hasattr(ws, "closed") and not ws.closed:
                            await ws.close()
                        elif hasattr(ws, "state") and ws.state.name != "CLOSED":
                            await ws.close()
                        else:
                            # 如果没有closed属性，直接尝试关闭
                            await ws.close()
                    except Exception:
                        # 如果关闭失败，忽略错误
                        pass
                elif self.websocket:
                    try:
                        if (
                            hasattr(self.websocket, "closed")
                            and not self.websocket.closed
                        ):
                            await self.websocket.close()
                        elif (
                            hasattr(self.websocket, "state")
                            and self.websocket.state.name != "CLOSED"
                        ):
                            await self.websocket.close()
                        else:
                            # 如果没有closed属性，直接尝试关闭
                            await self.websocket.close()
                    except Exception:
                        # 如果关闭失败，忽略错误
                        pass
            except Exception as ws_error:
                self.logger.bind(tag=TAG).error(f"关闭WebSocket连接时出错: {ws_error}")

            if self.tts:
                await self.tts.close()

            # 最后关闭线程池（避免阻塞）
            if self.executor:
                try:
                    self.executor.shutdown(wait=False)
                except Exception as executor_error:
                    self.logger.bind(tag=TAG).error(
                        f"关闭线程池时出错: {executor_error}"
                    )
                self.executor = None

            self.logger.bind(tag=TAG).info("连接资源已释放")
        except Exception as e:
            self.logger.bind(tag=TAG).error(f"关闭连接时出错: {e}")
        finally:
            # 确保停止事件被设置
            if self.stop_event:
                self.stop_event.set()

    def clear_queues(self):
        """清空所有任务队列"""
        if self.tts:
            self.logger.bind(tag=TAG).debug(
                f"开始清理: TTS队列大小={self.tts.tts_text_queue.qsize()}, 音频队列大小={self.tts.tts_audio_queue.qsize()}"
            )

            # 使用非阻塞方式清空队列
            for q in [
                self.tts.tts_text_queue,
                self.tts.tts_audio_queue,
                self.report_queue,
            ]:
                if not q:
                    continue
                while True:
                    try:
                        q.get_nowait()
                    except queue.Empty:
                        break

            self.logger.bind(tag=TAG).debug(
                f"清理结束: TTS队列大小={self.tts.tts_text_queue.qsize()}, 音频队列大小={self.tts.tts_audio_queue.qsize()}"
            )

    def reset_vad_states(self):
        self.client_audio_buffer = bytearray()
        self.client_have_voice = False
        self.client_voice_stop = False
        self.logger.bind(tag=TAG).debug("VAD states reset.")

    def chat_and_close(self, text):
        """Chat with the user and then close the connection"""
        try:
            # Use the existing chat method
            self.chat(text)

            # After chat is complete, close the connection
            self.close_after_chat = True
        except Exception as e:
            self.logger.bind(tag=TAG).error(f"Chat and close error: {str(e)}")

    async def _check_timeout(self):
        """检查连接超时"""
        try:
            while not self.stop_event.is_set():
                # 检查是否超时（只有在时间戳已初始化的情况下）
                if self.last_activity_time > 0.0:
                    current_time = time.time() * 1000
                    if (
                        current_time - self.last_activity_time
                        > self.timeout_seconds * 1000
                    ):
                        if not self.stop_event.is_set():
                            self.logger.bind(tag=TAG).info("连接超时，准备关闭")
                            # 设置停止事件，防止重复处理
                            self.stop_event.set()
                            # 使用 try-except 包装关闭操作，确保不会因为异常而阻塞
                            try:
                                await self.close(self.websocket)
                            except Exception as close_error:
                                self.logger.bind(tag=TAG).error(
                                    f"超时关闭连接时出错: {close_error}"
                                )
                        break
                # 每10秒检查一次，避免过于频繁
                await asyncio.sleep(10)
        except Exception as e:
            self.logger.bind(tag=TAG).error(f"超时检查任务出错: {e}")
        finally:
            self.logger.bind(tag=TAG).info("超时检查任务已退出")
