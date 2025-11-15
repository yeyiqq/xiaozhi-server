"""
路由处理器：统一处理所有路由指令（包括专业服务和工具函数）
"""
import json
import uuid
import asyncio
import time
from typing import Dict, Any, Optional
from config.logger import setup_logging
from core.utils.dialogue import Message
from core.providers.tts.dto.dto import TTSMessageDTO, SentenceType, ContentType
from core.handle.sendAudioHandle import send_stt_message
from plugins.register import Action, ActionResponse

TAG = __name__
logger = setup_logging()


class RoutingHandler:
    """路由处理器 - 统一处理所有路由指令"""
    
    def __init__(self, conn):
        self.conn = conn
        self.logger = setup_logging()
        # 后台任务队列（使用字典存储，key为task_id）
        self.background_tasks: Dict[str, Dict[str, Any]] = {}
    
    def parse_routing_instruction(self, intent_result: str) -> Optional[Dict[str, Any]]:
        """
        解析路由指令
        返回格式：
        {
            "routing": {
                "type": "路由类型",
                "original_query": "原始问题",
                "waiting_message": "等待提示",
                "arguments": {...}  # 可选，工具函数参数
            }
        }
        或 None（如果不是路由指令）
        """
        try:
            intent_data = json.loads(intent_result)
            # 检查是否是路由指令
            if "routing" in intent_data:
                return intent_data
        except json.JSONDecodeError:
            pass
        return None
    
    async def handle_routing(self, routing_data: Dict[str, Any], original_text: str):
        """
        处理路由指令
        1. 专业服务路由（code_generation等）：立即返回等待提示，后台异步处理
        2. 工具函数路由（get_weather等）：立即执行并返回结果
        """
        routing_info = routing_data.get("routing", {})
        routing_type = routing_info.get("type")
        original_query = routing_info.get("original_query", original_text)
        waiting_message = routing_info.get("waiting_message", f"正在为您处理{original_query}...")
        arguments = routing_info.get("arguments", {})
        
        # 特殊处理：continue_chat
        if routing_type == "continue_chat":
            return False  # 返回False让主LLM处理
        
        # 检查是否是工具函数路由（需要立即执行）
        tool_function_types = [
            "get_weather", "play_music", "query_database_with_b_model",
            "get_news_from_newsnow", "get_news_from_chinanews",
            "change_role", "handle_exit_intent", "result_for_context",
            "hass_get_state", "hass_set_state", "hass_play_music",
            "get_lunar"
        ]
        
        if routing_type in tool_function_types:
            # 工具函数路由：立即执行
            return await self._handle_tool_function_routing(
                routing_type, original_query, waiting_message, arguments, original_text
            )
        
        # 专业服务路由：后台异步处理
        task_id = str(uuid.uuid4().hex)
        
        # 阶段一：即时响应（0-500ms）
        self.logger.bind(tag=TAG).info(
            f"收到专业服务路由请求: type={routing_type}, task_id={task_id}"
        )
        
        # 立即发送等待提示
        await self._send_immediate_response(waiting_message, original_text)
        
        # 阶段二：后台异步处理
        self.conn.executor.submit(
            self._process_background_task,
            task_id,
            routing_type,
            original_query,
            original_text
        )
        
        return True
    
    async def _handle_tool_function_routing(
        self, 
        routing_type: str, 
        original_query: str, 
        waiting_message: str,
        arguments: Dict[str, Any],
        original_text: str
    ):
        """
        处理工具函数路由
        这些是即时工具，需要快速响应
        """
        # 特殊处理：result_for_context
        if routing_type == "result_for_context":
            await send_stt_message(self.conn, original_text)
            self.conn.client_abort = False
            
            def process_context_result():
                self.conn.dialogue.put(Message(role="user", content=original_text))
                from core.utils.current_time import get_current_time_info
                current_time, today_date, today_weekday, lunar_date = get_current_time_info()
                context_prompt = f"""当前时间：{current_time}
                                    今天日期：{today_date} ({today_weekday})
                                    今天农历：{lunar_date}

                                    请根据以上信息回答用户的问题：{original_text}"""
                response = self.conn.intent.replyResult(context_prompt, original_text)
                self._speak_text(response)
            
            self.conn.executor.submit(process_context_result)
            return True
        
        # 使用统一工具处理器执行函数
        await send_stt_message(self.conn, original_text)
        self.conn.client_abort = False
        
        def process_tool_routing():
            self.conn.dialogue.put(Message(role="user", content=original_text))
            
            # 使用统一工具处理器处理所有工具调用
            try:
                tool_call_data = {
                    "name": routing_type,  # 路由类型就是函数名
                    "id": str(uuid.uuid4().hex),
                    "arguments": json.dumps(arguments) if isinstance(arguments, dict) else arguments,
                }
                
                result = asyncio.run_coroutine_threadsafe(
                    self.conn.func_handler.handle_llm_function_call(
                        self.conn, tool_call_data
                    ),
                    self.conn.loop,
                ).result()
                
                if result:
                    if result.action == Action.RESPONSE:  # 直接回复前端
                        text = result.response
                        if text is not None:
                            self._speak_text(text)
                    elif result.action == Action.REQLLM:  # 调用函数后再请求llm生成回复
                        text = result.result
                        if text is not None and len(text) > 0:
                            # 【重要】对于数据库查询，只使用提示消息，不要传递原始问题，避免A模型自己回答
                            if hasattr(self.conn.intent, "replyResult"):
                                # 如果是数据库查询函数，只传递提示消息，不传递原始问题
                                if routing_type == "query_database_with_b_model":
                                    # 只使用提示消息生成回复，避免A模型看到原始问题后自己回答
                                    llm_result = self.conn.intent.replyResult(text, text)
                                else:
                                    llm_result = self.conn.intent.replyResult(text, original_text)
                                if llm_result is None:
                                    llm_result = text
                                self._speak_text(llm_result)
                            else:
                                # 如果没有replyResult方法，将函数结果添加到对话历史，然后调用主LLM生成回复
                                self.conn.dialogue.put(
                                    Message(
                                        role="assistant",
                                        tool_calls=[{
                                            "id": tool_call_data["id"],
                                            "function": {
                                                "arguments": tool_call_data["arguments"],
                                                "name": routing_type,
                                            },
                                            "type": "function",
                                            "index": 0,
                                        }]
                                    )
                                )
                                self.conn.dialogue.put(
                                    Message(
                                        role="tool",
                                        tool_call_id=tool_call_data["id"],
                                        content=text,
                                    )
                                )
                                # 调用主LLM生成最终回复
                                self.conn.chat(text, depth=1)
                    elif result.action == Action.NONE:  # 不回复（如播放音乐）
                        pass
                    elif result.action == Action.ERROR or result.action == Action.NOTFOUND:
                        error_text = result.response if result.response else result.result
                        if error_text:
                            self._speak_text(error_text)
            except Exception as e:
                self.logger.bind(tag=TAG).error(f"工具调用失败: {e}")
                self._speak_text(f"执行失败：{str(e)}")
        
        self.conn.executor.submit(process_tool_routing)
        return True
    
    async def _send_immediate_response(self, waiting_message: str, original_text: str):
        """发送即时响应"""
        # 发送用户消息确认
        await send_stt_message(self.conn, original_text)
        self.conn.client_abort = False
        
        # 生成sentence_id
        if not hasattr(self.conn, 'sentence_id') or not self.conn.sentence_id:
            self.conn.sentence_id = str(uuid.uuid4().hex)
        
        # 发送等待提示
        self.conn.dialogue.put(Message(role="user", content=original_text))
        self._speak_text(waiting_message)
        self.conn.dialogue.put(Message(role="assistant", content=waiting_message))
    
    def _process_background_task(
        self,
        task_id: str,
        routing_type: str,
        original_query: str,
        original_text: str
    ):
        """
        后台处理专业任务
        在独立线程中执行，不阻塞主流程
        """
        try:
            self.logger.bind(tag=TAG).info(
                f"开始后台处理任务: task_id={task_id}, type={routing_type}"
            )
            
            # 记录任务开始
            self.background_tasks[task_id] = {
                "type": routing_type,
                "status": "processing",
                "start_time": time.time(),
            }
            
            # 调用对应的专业服务
            result = self._call_professional_service(routing_type, original_query)
            
            # 阶段三：结果推送
            self._push_result(task_id, result, original_text)
            
            # 更新任务状态
            self.background_tasks[task_id]["status"] = "completed"
            self.background_tasks[task_id]["end_time"] = time.time()
            
        except Exception as e:
            self.logger.bind(tag=TAG).error(f"后台任务处理失败: {e}")
            error_message = f"处理失败：{str(e)}"
            self._push_result(task_id, error_message, original_text)
            self.background_tasks[task_id]["status"] = "failed"
            self.background_tasks[task_id]["error"] = str(e)
    
    def _call_professional_service(self, routing_type: str, query: str) -> str:
        """
        调用对应的专业服务
        这里可以根据routing_type调用不同的专业模型或服务
        """
        self.logger.bind(tag=TAG).info(f"调用专业服务: type={routing_type}")
        
        # 根据路由类型调用不同的服务
        if routing_type == "code_generation":
            return self._call_code_generation_service(query)
        elif routing_type == "knowledge_qa":
            return self._call_knowledge_qa_service(query)
        elif routing_type == "data_analysis":
            return self._call_data_analysis_service(query)
        elif routing_type == "financial_analysis":
            return self._call_financial_analysis_service(query)
        elif routing_type == "general_ai":
            return self._call_general_ai_service(query)
        else:
            return f"未知的路由类型: {routing_type}"
    
    def _call_code_generation_service(self, query: str) -> str:
        """调用代码生成服务"""
        # 使用主LLM生成代码
        if hasattr(self.conn, 'llm') and self.conn.llm:
            # 构建代码生成的系统提示
            system_prompt = (
                "你是一个专业的代码生成助手。\n"
                "请根据用户需求生成完整、可运行的代码，并添加必要的注释。\n"
                "如果用户要求处理特定场景（如重复元素），请特别关注并实现。"
            )
            user_prompt = query
            
            # 调用LLM生成代码
            if hasattr(self.conn.llm, 'response_no_stream'):
                result = self.conn.llm.response_no_stream(
                    system_prompt=system_prompt,
                    user_prompt=user_prompt
                )
                return result if result else "代码生成失败"
            else:
                # 如果没有response_no_stream方法，使用response方法
                responses = self.conn.llm.response(
                    session_id=self.conn.session_id,
                    dialogue=[{"role": "system", "content": system_prompt},
                             {"role": "user", "content": user_prompt}]
                )
                result = "".join([r for r in responses if isinstance(r, str)])
                return result if result else "代码生成失败"
        return "代码生成服务暂不可用"
    
    def _call_knowledge_qa_service(self, query: str) -> str:
        """调用知识问答服务"""
        if hasattr(self.conn, 'llm') and self.conn.llm:
            system_prompt = (
                "你是一个专业的知识问答助手。\n"
                "请提供准确、详细的答案，并引用相关来源。"
            )
            if hasattr(self.conn.llm, 'response_no_stream'):
                result = self.conn.llm.response_no_stream(
                    system_prompt=system_prompt,
                    user_prompt=query
                )
                return result if result else "知识问答服务暂不可用"
            else:
                responses = self.conn.llm.response(
                    session_id=self.conn.session_id,
                    dialogue=[{"role": "system", "content": system_prompt},
                             {"role": "user", "content": query}]
                )
                result = "".join([r for r in responses if isinstance(r, str)])
                return result if result else "知识问答服务暂不可用"
        return "知识问答服务暂不可用"
    
    def _call_data_analysis_service(self, query: str) -> str:
        """调用数据分析服务"""
        # TODO: 实现数据分析服务调用
        return "数据分析服务开发中..."
    
    def _call_financial_analysis_service(self, query: str) -> str:
        """调用财务分析服务"""
        # TODO: 实现财务分析服务调用
        return "财务分析服务开发中..."
    
    def _call_general_ai_service(self, query: str) -> str:
        """调用通用AI服务（兜底）"""
        if hasattr(self.conn, 'llm') and self.conn.llm:
            if hasattr(self.conn.llm, 'response_no_stream'):
                result = self.conn.llm.response_no_stream(
                    system_prompt="你是一个专业的AI助手。",
                    user_prompt=query
                )
                return result if result else "服务暂不可用"
            else:
                responses = self.conn.llm.response(
                    session_id=self.conn.session_id,
                    dialogue=[{"role": "system", "content": "你是一个专业的AI助手。"},
                             {"role": "user", "content": query}]
                )
                result = "".join([r for r in responses if isinstance(r, str)])
                return result if result else "服务暂不可用"
        return "服务暂不可用"
    
    def _push_result(self, task_id: str, result: str, original_text: str):
        """
        推送最终结果
        通过WebSocket推送结果给用户
        """
        try:
            self.logger.bind(tag=TAG).info(f"推送任务结果: task_id={task_id}")
            
            # 生成新的sentence_id用于推送结果
            push_sentence_id = str(uuid.uuid4().hex)
            
            # 构建推送消息
            push_message = f"✅ {result}"
            
            # 通过事件循环发送推送消息
            if hasattr(self.conn, 'loop') and self.conn.loop.is_running():
                asyncio.run_coroutine_threadsafe(
                    self._send_push_message(push_message, push_sentence_id),
                    self.conn.loop
                ).result()
            
            # 更新对话历史
            self.conn.dialogue.put(
                Message(role="assistant", content=push_message)
            )
            
        except Exception as e:
            self.logger.bind(tag=TAG).error(f"推送结果失败: {e}")
    
    async def _send_push_message(self, message: str, sentence_id: str):
        """发送推送消息"""
        # 发送推送消息
        self.conn.tts.tts_text_queue.put(
            TTSMessageDTO(
                sentence_id=sentence_id,
                sentence_type=SentenceType.FIRST,
                content_type=ContentType.ACTION,
            )
        )
        
        self.conn.tts.tts_one_sentence(
            self.conn,
            ContentType.TEXT,
            content_detail=message
        )
        
        self.conn.tts.tts_text_queue.put(
            TTSMessageDTO(
                sentence_id=sentence_id,
                sentence_type=SentenceType.LAST,
                content_type=ContentType.ACTION,
            )
        )
    
    def _speak_text(self, text: str):
        """语音输出文本"""
        if not hasattr(self.conn, 'sentence_id') or not self.conn.sentence_id:
            self.conn.sentence_id = str(uuid.uuid4().hex)
        
        self.conn.tts.tts_text_queue.put(
            TTSMessageDTO(
                sentence_id=self.conn.sentence_id,
                sentence_type=SentenceType.FIRST,
                content_type=ContentType.ACTION,
            )
        )
        self.conn.tts.tts_one_sentence(
            self.conn,
            ContentType.TEXT,
            content_detail=text
        )
        self.conn.tts.tts_text_queue.put(
            TTSMessageDTO(
                sentence_id=self.conn.sentence_id,
                sentence_type=SentenceType.LAST,
                content_type=ContentType.ACTION,
            )
        )
    
    def get_task_status(self, task_id: str) -> Dict[str, Any]:
        """获取任务状态"""
        return self.background_tasks.get(task_id, {})

