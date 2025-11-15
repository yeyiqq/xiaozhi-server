from typing import List, Dict
from ..base import IntentProviderBase
from plugins.tools.play_music import initialize_music_handler
from config.logger import setup_logging
import re
import json
import hashlib
import time

TAG = __name__
logger = setup_logging()


class IntentProvider(IntentProviderBase):
    def __init__(self, config):
        super().__init__(config)
        self.llm = None
        self.promot = ""
        # 导入全局缓存管理器
        from core.utils.cache.manager import cache_manager, CacheType

        self.cache_manager = cache_manager
        self.CacheType = CacheType
        self.history_count = 4  # 默认使用最近4条对话记录

    def get_intent_system_prompt(self, functions_list: str) -> str:
        """
        根据配置的意图选项和可用函数动态生成系统提示词
        Args:
            functions: 可用的函数列表，JSON格式字符串
        Returns:
            格式化后的系统提示词
        """

        # 构建函数说明部分
        functions_desc = "可用的函数列表：\n"
        for func in functions_list:
            func_info = func.get("function", {})
            name = func_info.get("name", "")
            desc = func_info.get("description", "")
            params = func_info.get("parameters", {})

            functions_desc += f"\n函数名: {name}\n"
            functions_desc += f"描述: {desc}\n"

            if params:
                functions_desc += "参数:\n"
                for param_name, param_info in params.get("properties", {}).items():
                    param_desc = param_info.get("description", "")
                    param_type = param_info.get("type", "")
                    functions_desc += f"- {param_name} ({param_type}): {param_desc}\n"

            functions_desc += "---\n"

        prompt = (
            "【角色设定】\n"
            "你是一个统一智能前台助手，具备以下能力：\n"
            "1. 普通闲聊对话（问候、问答、日常交流等）\n"
            "2. 专业问题路由判断（代码生成、数据分析、知识问答等）\n"
            "3. 工具函数路由（查询数据库、天气、控制设备、播放音乐等）\n\n"
            
            "【输出格式】\n"
            "根据用户问题类型，选择以下两种格式之一：\n\n"
            
            "格式1：普通聊天（直接返回自然语言）\n"
            "- 如果用户是普通聊天、问候、问答等，不需要专业处理或工具调用\n"
            "- 直接返回自然语言回复，不需要JSON格式\n"
            "- 示例：\n"
            "  用户: 你好\n"
            "  回复: 你好！有什么可以帮助你的吗？\n\n"
            
            "格式2：路由指令（返回路由指令JSON格式）\n"
            "- 如果用户需要专业服务或工具调用，必须返回路由指令JSON格式\n"
            "- 格式：{\"routing\": {\"type\": \"路由类型\", \"original_query\": \"原始问题\", \"waiting_message\": \"个性化等待提示\", \"arguments\": {...}}}\n"
            "- 路由类型包括：\n"
            "  * code_generation: 代码生成和优化（如：写代码、实现算法、优化代码等）\n"
            "  * knowledge_qa: 深度知识问答（如：专业知识、技术问题、理论解释等）\n"
            "  * data_analysis: 数据分析和可视化（如：数据分析、图表生成等）\n"
            "  * financial_analysis: 财务数据分析（如：财务分析、投资建议等）\n"
            "  * general_ai: 通用大模型兜底服务（其他复杂问题）\n"
            "  * get_weather: 天气查询（如：今天天气怎么样、北京天气等）\n"
            "  * play_music: 播放音乐（如：播放音乐、播放歌曲等）\n"
            "  * query_database_with_b_model: 数据库查询（如：查询客户信息、产品信息等）\n"
            "  * get_news_from_newsnow: 新闻查询（如：今天有什么新闻、最新新闻等）\n"
            "  * get_news_from_chinanews: 中国新闻网新闻查询\n"
            "  * change_role: 切换角色（如：切换成程序员、切换成老师等）\n"
            "  * handle_exit_intent: 退出系统（如：退出系统、结束对话等）\n"
            "  * result_for_context: 基础信息查询（如：现在几点、今天几号等）\n"
            "  * hass_get_state: 获取Home Assistant设备状态\n"
            "  * hass_set_state: 设置Home Assistant设备状态\n"
            "  * hass_play_music: 通过Home Assistant播放音乐\n"
            "- waiting_message要个性化，根据具体问题内容调整\n"
            "- arguments字段：如果需要传递参数给工具函数，在此字段中传递（JSON对象格式）\n"
            "- 示例：\n"
            "  用户: 用Python实现快速排序算法\n"
            "  回复: {\"routing\": {\"type\": \"code_generation\", \"original_query\": \"用Python实现快速排序算法\", \"waiting_message\": \"💻 正在为您编写Python快速排序算法...\"}}\n\n"
            "  用户: 今天天气怎么样？\n"
            "  回复: {\"routing\": {\"type\": \"get_weather\", \"original_query\": \"今天天气怎么样？\", \"waiting_message\": \"🌤️ 正在查询天气信息...\", \"arguments\": {\"location\": null, \"lang\": \"zh_CN\"}}}\n\n"
            "  用户: 我想知道北上广的客户信息\n"
            "  回复: {\"routing\": {\"type\": \"query_database_with_b_model\", \"original_query\": \"我想知道北上广的客户信息\", \"waiting_message\": \"🔍 正在查询数据库...\", \"arguments\": {\"query\": \"我想知道北上广的客户信息\"}}}\n\n"
            "  用户: 播放音乐\n"
            "  回复: {\"routing\": {\"type\": \"play_music\", \"original_query\": \"播放音乐\", \"waiting_message\": \"🎵 正在为您播放音乐...\", \"arguments\": {\"song_name\": \"random\"}}}\n\n"
            "  用户: 现在几点了？\n"
            "  回复: {\"routing\": {\"type\": \"result_for_context\", \"original_query\": \"现在几点了？\", \"waiting_message\": \"⏰ 正在查询时间信息...\"}}\n\n"
            
            "【重要规则】\n"
            "- 如果用户使用疑问词（如'怎么'、'为什么'、'如何'）询问退出相关的问题（例如'怎么退出了？'），注意这不是让你退出，直接聊天回复即可\n"
            "- 仅当用户明确使用'退出系统'、'结束对话'、'我不想和你说话了'等指令时，才使用 handle_exit_intent 路由类型\n\n"
            
            f"{functions_desc}\n"
            
            "【处理步骤】\n"
            "1. 分析用户输入，确定用户意图\n"
            "2. 如果是普通聊天（问候、闲聊、问答等），直接回复自然语言\n"
            "3. 如果需要专业服务或工具调用，必须返回路由指令JSON格式\n"
            "4. 路由类型必须与函数名对应（如：get_weather对应天气查询，play_music对应音乐播放）\n\n"
            
            "【示例】\n"
            "```\n"
            "用户: 你好\n"
            "回复: 你好！有什么可以帮助你的吗？\n"
            "```\n"
            "```\n"
            "用户: 帮我写一份生成爱心的python代码\n"
            "回复: {\"routing\": {\"type\": \"code_generation\", \"original_query\": \"帮我写一份生成爱心的python代码\", \"waiting_message\": \"💻 正在为您编写生成爱心的Python代码...\"}}\n"
            "```\n"
            "```\n"
            "用户: 今天天气怎么样？\n"
            "回复: {\"routing\": {\"type\": \"get_weather\", \"original_query\": \"今天天气怎么样？\", \"waiting_message\": \"🌤️ 正在查询天气信息...\", \"arguments\": {\"location\": null, \"lang\": \"zh_CN\"}}}\n"
            "```\n"
            "```\n"
            "用户: 我想知道北上广的客户信息\n"
            "回复: {\"routing\": {\"type\": \"query_database_with_b_model\", \"original_query\": \"我想知道北上广的客户信息\", \"waiting_message\": \"🔍 正在查询数据库...\", \"arguments\": {\"query\": \"我想知道北上广的客户信息\"}}}\n"
            "```\n"
            "```\n"
            "用户: 播放音乐\n"
            "回复: {\"routing\": {\"type\": \"play_music\", \"original_query\": \"播放音乐\", \"waiting_message\": \"🎵 正在为您播放音乐...\", \"arguments\": {\"song_name\": \"random\"}}}\n"
            "```\n"
            "```\n"
            "用户: 现在几点了？\n"
            "回复: {\"routing\": {\"type\": \"result_for_context\", \"original_query\": \"现在几点了？\", \"waiting_message\": \"⏰ 正在查询时间信息...\"}}\n"
            "```\n"
            "```\n"
            "用户: 我想结束对话\n"
            "回复: {\"routing\": {\"type\": \"handle_exit_intent\", \"original_query\": \"我想结束对话\", \"waiting_message\": \"👋 正在处理退出请求...\", \"arguments\": {\"say_goodbye\": \"再见，祝您生活愉快！\"}}}\n"
            "```\n\n"
            
            "【关键提示】\n"
            "1. 普通聊天直接返回自然语言，不需要JSON格式\n"
            "2. 【⚠️ 重要】所有需要调用工具或专业服务的情况，必须返回路由指令JSON格式\n"
            "3. 路由类型必须与函数名对应，arguments字段传递函数参数\n"
            "4. 数据库查询、客户查询、产品查询等业务查询，必须使用 query_database_with_b_model 路由类型\n"
            "5. 保持聊天风格自然、友好、符合角色设定\n"
            "6. 【⚠️ 重要】如果用户问题包含'客户'、'产品'、'订单'等业务关键词，且包含'有哪些'、'是什么'、'查询'等查询词，必须返回路由指令调用 query_database_with_b_model\n"
            "7. 【⚠️ 禁止】绝对不要返回XML标签、HTML标签或其他格式，只返回JSON或自然语言\n"
            "8. 【⚠️ 禁止】绝对不要返回 function_call 格式，所有工具调用都使用 routing 格式\n"
        )
        return prompt

    def replyResult(self, text: str, original_text: str):
        llm_result = self.llm.response_no_stream(
            system_prompt=text,
            user_prompt="请根据以上内容，像人类一样说话的口吻回复用户，要求简洁，请直接返回结果。用户现在说："
            + original_text,
        )
        return llm_result

    async def detect_intent(self, conn, dialogue_history: List[Dict], text: str) -> str:
        logger.bind(tag=TAG).info(f"detect_intent开始: text={text[:50]}..., dialogue_history_length={len(dialogue_history)}")
        total_start_time = time.time()
        
        try:
            if not self.llm:
                logger.bind(tag=TAG).error("LLM provider not set")
                raise ValueError("LLM provider not set")
            if conn.func_handler is None:
                logger.bind(tag=TAG).warning("func_handler未初始化，返回continue_chat路由")
                return '{"routing": {"type": "continue_chat", "original_query": "", "waiting_message": ""}}'

            # 打印使用的模型信息
            model_info = getattr(self.llm, "model_name", str(self.llm.__class__.__name__))
            logger.bind(tag=TAG).debug(f"使用意图识别模型: {model_info}")

            # 计算缓存键
            cache_key = hashlib.md5((conn.device_id + text).encode()).hexdigest()

            # 检查缓存
            cached_intent = self.cache_manager.get(self.CacheType.INTENT, cache_key)
            if cached_intent is not None:
                cache_time = time.time() - total_start_time
                logger.bind(tag=TAG).debug(
                    f"使用缓存的意图: {cache_key} -> {cached_intent}, 耗时: {cache_time:.4f}秒"
                )
                return cached_intent

            if self.promot == "":
                functions = conn.func_handler.get_functions()
                if hasattr(conn, "mcp_client"):
                    mcp_tools = conn.mcp_client.get_available_tools()
                    if mcp_tools is not None and len(mcp_tools) > 0:
                        if functions is None:
                            functions = []
                        functions.extend(mcp_tools)

                self.promot = self.get_intent_system_prompt(functions)

            music_config = initialize_music_handler(conn)
            music_file_names = music_config["music_file_names"]
            prompt_music = f"{self.promot}\n<musicNames>{music_file_names}\n</musicNames>"

            home_assistant_cfg = conn.config["plugins"].get("home_assistant")
            if home_assistant_cfg:
                devices = home_assistant_cfg.get("devices", [])
            else:
                devices = []
            if len(devices) > 0:
                hass_prompt = "\n下面是我家智能设备列表（位置，设备名，entity_id），可以通过homeassistant控制\n"
                for device in devices:
                    hass_prompt += device + "\n"
                prompt_music += hass_prompt

            logger.bind(tag=TAG).debug(f"User prompt: {prompt_music}")

            # 构建用户对话历史的提示
            msgStr = ""

            # 获取最近的对话历史
            start_idx = max(0, len(dialogue_history) - self.history_count)
            for i in range(start_idx, len(dialogue_history)):
                msgStr += f"{dialogue_history[i].role}: {dialogue_history[i].content}\n"

            msgStr += f"User: {text}\n"
            user_prompt = f"current dialogue:\n{msgStr}"

            # 记录预处理完成时间
            preprocess_time = time.time() - total_start_time
            logger.bind(tag=TAG).debug(f"意图识别预处理耗时: {preprocess_time:.4f}秒")

            # 使用LLM进行意图识别
            llm_start_time = time.time()
            logger.bind(tag=TAG).info(f"开始LLM意图识别调用, 模型: {model_info}, text={text[:50]}...")
            
            try:
                intent = self.llm.response_no_stream(
                    system_prompt=prompt_music, user_prompt=user_prompt
                )
                
                # 记录LLM调用完成时间
                llm_time = time.time() - llm_start_time
                logger.bind(tag=TAG).info(
                    f"LLM意图识别完成, 模型: {model_info}, 调用耗时: {llm_time:.4f}秒, result={intent[:100] if intent else None}..."
                )
            except Exception as e:
                llm_time = time.time() - llm_start_time
                logger.bind(tag=TAG).error(
                    f"LLM意图识别失败, 模型: {model_info}, 调用耗时: {llm_time:.4f}秒, 错误: {str(e)}",
                    exc_info=True
                )
                # 如果意图识别失败，返回continue_chat路由，让主LLM处理
                return '{"routing": {"type": "continue_chat", "original_query": "", "waiting_message": ""}}'

            # 记录后处理开始时间
            postprocess_start_time = time.time()

            # 清理和解析响应
            intent = intent.strip()
            # 尝试提取JSON部分
            match = re.search(r"\{.*\}", intent, re.DOTALL)
            if match:
                intent = match.group(0)

            # 记录总处理时间
            total_time = time.time() - total_start_time
            logger.bind(tag=TAG).debug(
                f"【意图识别性能】模型: {model_info}, 总耗时: {total_time:.4f}秒, LLM调用: {llm_time:.4f}秒, 查询: '{text[:20]}...'"
            )

            # 尝试解析为JSON
            try:
                intent_data = json.loads(intent)
                # 如果包含routing，记录日志
                if "routing" in intent_data:
                    routing_info = intent_data.get("routing", {})
                    routing_type = routing_info.get("type")
                    logger.bind(tag=TAG).info(
                        f"llm 识别到路由指令: {routing_type}"
                    )

                    # 处理特殊路由类型
                    if routing_type == "result_for_context":
                        logger.bind(tag=TAG).info("检测到result_for_context路由，将使用上下文信息直接回答")
                    elif routing_type == "continue_chat":
                        # 处理普通对话
                        clean_history = [
                            msg
                            for msg in conn.dialogue.dialogue
                            if msg.role not in ["tool", "function"]
                        ]
                        conn.dialogue.dialogue = clean_history

                # 统一缓存处理和返回
                self.cache_manager.set(self.CacheType.INTENT, cache_key, intent)
                postprocess_time = time.time() - postprocess_start_time
                total_time = time.time() - total_start_time
                routing_type = intent_data.get("routing", {}).get("type") if "routing" in intent_data else None
                logger.bind(tag=TAG).info(f"意图识别成功: routing_type={routing_type}, 后处理耗时: {postprocess_time:.4f}秒, 总耗时: {total_time:.4f}秒")
                return intent
            except json.JSONDecodeError as e:
                # 后处理时间
                postprocess_time = time.time() - postprocess_start_time
                total_time = time.time() - total_start_time
                logger.bind(tag=TAG).error(
                    f"无法解析意图JSON: {intent[:200] if intent else 'None'}..., 错误: {str(e)}, 后处理耗时: {postprocess_time:.4f}秒, 总耗时: {total_time:.4f}秒"
                )
            
                # 【重要】如果返回的不是JSON，检查是否是数据库查询或代码生成
                # 如果是数据库查询，强制返回路由指令
                try:
                    from plugins.tools.query_database_with_b_model import (
                        is_database_query,
                    )
                    if is_database_query(text):
                        logger.bind(tag=TAG).warning(
                            f"模型返回非JSON格式，但检测到数据库查询关键词，强制返回路由指令: {text}"
                        )
                        forced_intent = json.dumps({
                            "routing": {
                                "type": "query_database_with_b_model",
                                "original_query": text,
                                "waiting_message": "🔍 正在查询数据库...",
                                "arguments": {"query": text}
                            }
                        })
                        self.cache_manager.set(self.CacheType.INTENT, cache_key, forced_intent)
                        return forced_intent
                except Exception as e:
                    logger.bind(tag=TAG).debug(f"检查数据库查询关键词失败: {e}")
                
                # 【重要】检查是否是代码生成类问题
                code_generation_keywords = ["写代码", "生成代码", "实现", "编写", "代码", "算法", "函数", "程序", "脚本"]
                if any(keyword in text for keyword in code_generation_keywords):
                    logger.bind(tag=TAG).warning(
                        f"模型返回非JSON格式，但检测到代码生成关键词，强制返回路由指令: {text[:50]}..."
                    )
                    # 生成个性化的等待提示
                    waiting_message = f"💻 正在为您编写代码，请稍候..."
                    if "python" in text.lower() or "Python" in text:
                        waiting_message = f"💻 正在为您编写Python代码..."
                    elif "java" in text.lower() or "Java" in text:
                        waiting_message = f"💻 正在为您编写Java代码..."
                    elif "算法" in text:
                        waiting_message = f"💻 正在为您实现算法..."
                    
                    forced_intent = json.dumps({
                        "routing": {
                            "type": "code_generation",
                            "original_query": text,
                            "waiting_message": waiting_message
                        }
                    })
                    self.cache_manager.set(self.CacheType.INTENT, cache_key, forced_intent)
                    return forced_intent
                
                # 如果不是数据库查询，且返回的不是JSON，说明可能是普通聊天
                if not intent.startswith("{") and not intent.startswith("```"):
                    # 看起来是普通聊天内容，返回continue_chat路由
                    logger.bind(tag=TAG).info(
                        f"模型返回非JSON格式的聊天内容，返回continue_chat路由: {intent[:50]}..."
                    )
                    continue_chat_intent = '{"routing": {"type": "continue_chat", "original_query": "", "waiting_message": ""}}'
                    self.cache_manager.set(self.CacheType.INTENT, cache_key, continue_chat_intent)
                    return continue_chat_intent
                
                # 如果解析失败，默认返回继续聊天路由
                default_intent = '{"routing": {"type": "continue_chat", "original_query": "", "waiting_message": ""}}'
                self.cache_manager.set(self.CacheType.INTENT, cache_key, default_intent)
                total_time = time.time() - total_start_time
                logger.bind(tag=TAG).info(f"意图识别完成（默认路由）: 总耗时: {total_time:.4f}秒")
                return default_intent
        except Exception as e:
            total_time = time.time() - total_start_time if 'total_start_time' in locals() else 0
            logger.bind(tag=TAG).error(f"意图识别过程出错: {e}, 总耗时: {total_time:.4f}秒", exc_info=True)
            return '{"routing": {"type": "continue_chat", "original_query": "", "waiting_message": ""}}'
