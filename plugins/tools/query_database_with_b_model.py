"""
数据库查询插件 - 使用B模型进行数据库查询，支持异步处理
"""
import json
import asyncio
import uuid
from typing import Optional
from config.logger import setup_logging
from plugins.register import register_function, ToolType, ActionResponse, Action
from core.providers.b_model_client import BModelClient

TAG = __name__
logger = setup_logging()

# 用于存储每个连接的B模型客户端和待处理任务
_connection_clients = {}
_connection_tasks = {}


QUERY_DATABASE_FUNCTION_DESC = {
    "type": "function",
    "function": {
        "name": "query_database_with_b_model",
        "description": (
            "【数据库查询专用函数 - 最高优先级 - 必须调用，禁止自己回答】"
            "\n\n【⚠️ 核心规则 - 必须严格遵守】"
            "\n如果用户问题中包含以下业务关键词，你必须调用此函数，绝对不要自己编造答案："
            "\n- 包含'客户' + ('有哪些'/'是什么'/'查询'/'情况'/'信息'/'列表'/'详情') → 必须调用此函数"
            "\n- 包含'产品' + ('有哪些'/'是什么'/'查询'/'情况'/'信息'/'列表'/'详情') → 必须调用此函数"
            "\n- 包含'员工' + ('有哪些'/'是什么'/'查询'/'情况'/'信息'/'列表'/'详情') → 必须调用此函数"
            "\n- 包含'订单' + ('有哪些'/'是什么'/'查询'/'情况'/'信息'/'列表'/'详情') → 必须调用此函数"
            "\n- 包含'数据'/'统计'/'报表' + '查询' → 必须调用此函数"
            "\n\n【🚫 禁止行为】"
            "\n- 绝对不要自己编造客户数据、产品信息、订单数据等"
            "\n- 绝对不要猜测或假设数据库中的内容"
            "\n- 如果问题涉及业务数据查询，必须调用此函数获取真实数据"
            "\n- 不要因为问题中包含城市名就误判为天气查询，如果问的是'客户'、'产品'等业务数据，必须调用此函数"
            "\n\n【✅ 必须调用的场景示例】"
            "\n- '我想知道北上广的客户有哪些' → 必须调用此函数（query='我想知道北上广的客户有哪些'），不要自己回答"
            "\n- '我想知道北上广的客户情况' → 必须调用此函数（query='我想知道北上广的客户情况'），不要自己回答"
            "\n- '我想知道北上广的客户信息' → 必须调用此函数（query='我想知道北上广的客户信息'），不要自己回答"
            "\n- '上海的客户有哪些' → 必须调用此函数（query='上海的客户有哪些'），不要自己回答"
            "\n- '简思科技的产品有哪些' → 必须调用此函数（query='简思科技的产品有哪些'），不要自己回答"
            "\n- '查询上海的客户列表' → 必须调用此函数（query='查询上海的客户列表'），不要自己回答"
            "\n\n【❌ 不要调用的场景】"
            "\n- '今天上海天气怎么样' → 调用天气查询函数，不要调用此函数"
            "\n- '北京天气' → 调用天气查询函数，不要调用此函数"
            "\n\n【🔄 异步处理机制】"
            "\n此函数是异步的，调用后会立即返回提示消息'我正在查询相关信息，请稍等。在这个过程中，你还有什么其他需要帮助的吗？'"
            "\n你应该自然地回复这个消息，并可以继续回答用户的其他问题。"
            "\n当查询完成后，你会收到结果，然后自然地将其融入对话中。"
            "\n\n【判断逻辑】"
            "\n1. 如果问题包含'客户'、'产品'、'员工'、'订单'等业务关键词，且包含'有哪些'、'是什么'、'查询'、'情况'、'信息'等查询词 → 必须调用此函数，不要自己回答"
            "\n2. 即使问题中包含城市名（如'北上广'、'上海'），但如果问的是'客户有哪些'、'客户情况'、'客户信息'、'产品有哪些'，也是数据库查询，必须调用此函数"
            "\n3. 只有当用户明确问'天气'、'温度'、'降雨'等天气相关问题时，才调用天气查询函数"
        ),
        "parameters": {
            "type": "object",
            "properties": {
                "query": {
                    "type": "string",
                    "description": "用户提出的需要查询数据库的问题，保持原样传递，不要修改或提取城市名",
                },
            },
            "required": ["query"],
        },
    },
}


def get_b_model_client(conn) -> Optional[BModelClient]:
    """获取或创建B模型客户端"""
    conn_id = id(conn)
    
    if conn_id not in _connection_clients:
        # 从配置中获取B模型API配置
        b_model_config = conn.config.get("b_model", {})
        if not b_model_config:
            logger.bind(tag=TAG).warning("B模型配置未找到")
            return None
        
        api_url = b_model_config.get("api_url", "")
        api_token = b_model_config.get("api_token", "")
        
        if not api_url or not api_token:
            logger.bind(tag=TAG).warning("B模型API配置不完整")
            return None
        
        _connection_clients[conn_id] = BModelClient(
            api_url=api_url,
            api_token=api_token,
            timeout=b_model_config.get("timeout", 180)  # 默认180秒（3分钟）
        )
    
    return _connection_clients[conn_id]


async def process_b_model_result(conn, original_query: str, b_model_result: dict):
    """
    处理B模型返回的结果，将其整合到对话历史并触发A模型重新处理
    
    Args:
        conn: 连接对象
        original_query: 原始查询问题
        b_model_result: B模型返回的结果
    """
    try:
        # 检查B模型返回的错误
        if "error" in b_model_result:
            error_msg = b_model_result.get("error", "查询失败")
            logger.bind(tag=TAG).warning(f"B模型返回错误: {error_msg}")
            # 构造错误消息，让A模型告知用户查询失败
            # 【重要】使用明确的格式，告诉A模型这是查询结果，需要直接回复用户
            error_context = (
                f"系统通知：关于\"{original_query}\"的数据库查询已完成，查询失败。\n"
                f"错误信息：{error_msg}\n\n"
                f"【重要指示】请根据上述错误信息直接回复用户，告知用户查询失败的原因，并建议稍后再试或检查查询条件。"
                f"查询已经完成（虽然失败），不需要再次查询数据库或调用工具。"
            )
            
            from core.utils.dialogue import Message
            conn.dialogue.put(Message(role="user", content=error_context))
            # 【重要】使用 depth=1 防止再次触发 query_database_with_b_model，避免无限循环
            conn.executor.submit(conn.chat, error_context, depth=1)
            return
        
        answer = b_model_result.get("answer", "")
        conversation_id = b_model_result.get("conversation_id", "")
        
        # 【重要】记录完整的B模型响应，便于调试
        logger.bind(tag=TAG).debug(f"B模型完整响应: {json.dumps(b_model_result, ensure_ascii=False, indent=2)}")
        
        # 检查answer字段是否包含错误信息（可能是字符串格式的错误）
        if isinstance(answer, str):
            # 定义错误关键词列表
            error_keywords = ["error", "失败", "无法", "错误", "异常", "exception", "failed", "unable"]
            answer_lower = answer.lower()
            
            # 检查是否包含错误关键词
            has_error = any(keyword in answer_lower for keyword in error_keywords)
            
            if has_error:
                # 首先尝试从answer中提取JSON格式的错误信息
                error_msg = None
                try:
                    import re
                    json_match = re.search(r'\{[^}]+\}', answer)
                    if json_match:
                        error_json = json.loads(json_match.group())
                        if "error" in error_json:
                            error_msg = error_json.get("error", "查询失败")
                except:
                    pass
                
                # 如果没有提取到JSON错误信息，直接使用answer作为错误消息
                if not error_msg:
                    # 如果answer很短（可能是纯错误消息），直接使用
                    if len(answer) < 200:
                        error_msg = answer
                    else:
                        # 如果answer很长，提取前100字符作为错误提示
                        error_msg = answer[:100] + "..."
                
                logger.bind(tag=TAG).warning(
                    f"B模型返回错误（从answer字段检测）: {error_msg}\n"
                    f"完整answer内容: {answer[:500]}..."
                )
                
                # 构造错误消息，让A模型告知用户查询失败
                # 【重要】使用明确的格式，告诉A模型这是查询结果，需要直接回复用户
                error_context = (
                    f"系统通知：关于\"{original_query}\"的数据库查询已完成，查询失败。\n"
                    f"错误信息：{error_msg}\n\n"
                    f"【重要指示】请根据上述错误信息直接回复用户，告知用户查询失败的原因，并建议稍后再试或检查查询条件。"
                    f"查询已经完成（虽然失败），不需要再次查询数据库或调用工具。"
                )
                
                from core.utils.dialogue import Message
                conn.dialogue.put(Message(role="user", content=error_context))
                # 【重要】使用 depth=1 防止再次触发 query_database_with_b_model，避免无限循环
                conn.executor.submit(conn.chat, error_context, depth=1)
                return
        
        if not answer:
            logger.bind(tag=TAG).warning("B模型返回结果为空")
            # 构造空结果消息，让A模型告知用户没有找到数据
            # 【重要】使用明确的格式，告诉A模型这是查询结果，需要直接回复用户
            empty_context = (
                f"系统通知：关于\"{original_query}\"的数据库查询已完成，查询结果为空。\n"
                f"没有找到相关数据。\n\n"
                f"【重要指示】请根据上述查询结果直接回复用户，告知用户没有找到相关信息，并建议调整查询条件。"
                f"查询已经完成，不需要再次查询数据库或调用工具。"
            )
            
            from core.utils.dialogue import Message
            conn.dialogue.put(Message(role="user", content=empty_context))
            # 【重要】使用 depth=1 防止再次触发 query_database_with_b_model，避免无限循环
            conn.executor.submit(conn.chat, empty_context, depth=1)
            return
        
        logger.bind(tag=TAG).info(f"B模型返回结果: {answer[:100]}...")
        
        # 【重要】检查answer长度，如果太长，进行截断或摘要
        # B模型API可能对输出长度有限制（如80000字符）
        MAX_ANSWER_LENGTH = 50000  # 保留安全余量
        if len(answer) > MAX_ANSWER_LENGTH:
            logger.bind(tag=TAG).warning(
                f"B模型返回结果过长: {len(answer)} 字符，截断到 {MAX_ANSWER_LENGTH} 字符"
            )
            # 截断并添加提示
            answer = answer[:MAX_ANSWER_LENGTH] + f"\n\n（注：结果已截断，原始结果长度为{len(answer)}字符）"
        
        # 构造上下文信息，让A模型自然地融入B模型的结果
        # 【重要】使用明确的格式，告诉A模型这是查询结果，需要直接回复用户，不要再查询或调用工具
        # 格式：系统通知：关于"XXX"的数据库查询已完成，查询结果如下：YYY。请根据这个结果直接回复用户，告知用户查询结果，不要再次查询或调用工具。
        context_message = (
            f"系统通知：关于\"{original_query}\"的数据库查询已完成，查询结果如下：\n"
            f"{answer}\n\n"
            f"【重要指示】请根据上述查询结果直接回复用户，告知用户查询结果。"
            f"查询已经完成，不需要再次查询数据库或调用工具。"
            f"如果结果是错误或权限不足，请告知用户具体原因。"
            f"如果结果是成功信息，请用自然语言告知用户。"
        )
        
        # 将B模型的回答添加到对话历史（作为用户消息，触发A模型回复）
        from core.utils.dialogue import Message
        conn.dialogue.put(Message(role="user", content=context_message))
        
        # 触发A模型重新处理（异步，不阻塞）
        # A模型会自然地回复，将B模型的结果融入对话
        # 【重要】使用 depth=1 防止再次触发 query_database_with_b_model，避免无限循环
        logger.bind(tag=TAG).info(f"触发A模型重新处理，B模型结果已整合，A模型将自然地融入结果（depth=1，防止循环调用）")
        
        # 使用线程池执行chat方法（因为chat是同步方法）
        # 这样A模型会在后台处理B模型的结果，不会阻塞其他对话
        # A模型会自然地回复用户，就像它刚刚获得了这些信息一样
        # 传入 depth=1 表示这是B模型的回调，不应该再次调用 query_database_with_b_model
        conn.executor.submit(conn.chat, context_message, depth=1)
        
    except Exception as e:
        logger.bind(tag=TAG).error(f"处理B模型结果时出错: {e}")
        import traceback
        logger.bind(tag=TAG).error(f"错误详情: {traceback.format_exc()}")


async def call_b_model_async(conn, query: str, conversation_id: str = ""):
    """
    异步调用B模型API
    
    Args:
        conn: 连接对象
        query: 查询问题
        conversation_id: 会话ID
    """
    try:
        client = get_b_model_client(conn)
        if not client:
            logger.bind(tag=TAG).error("无法获取B模型客户端")
            return
        
        # 调用B模型API
        result = await client.query(query, conversation_id=conversation_id)
        
        if result:
            # 处理结果（包括错误情况）
            await process_b_model_result(conn, query, result)
        else:
            logger.bind(tag=TAG).warning("B模型API调用失败，结果为空")
            # 即使返回None，也尝试处理，告知用户查询失败
            await process_b_model_result(conn, query, {"error": "API调用失败，请稍后再试"})
            
    except Exception as e:
        logger.bind(tag=TAG).error(f"异步调用B模型时出错: {e}")


# 数据库查询关键词列表
DATABASE_QUERY_KEYWORDS = [
    "客户", "员工", "订单", "产品", "数据", "统计", "报表", "信息", 
    "列表", "详情", "查询", "查找", "搜索", "有哪些", "是什么",
    "销售", "财务", "库存", "项目", "部门", "公司", "企业",
    "记录", "档案", "资料", "情况", "状态"
]

# 非数据库查询关键词（用于排除）
NON_DATABASE_KEYWORDS = [
    "天气", "温度", "降雨", "晴天", "多云", "下雨",
    "新闻", "播放", "音乐", "歌曲",
    "时间", "日期", "几点", "星期"
]


def is_database_query(query: str) -> bool:
    """
    判断用户问题是否需要进行数据库查询
    
    Args:
        query: 用户查询问题
        
    Returns:
        bool: True表示需要数据库查询，False表示不需要
    """
    query_lower = query.lower()
    
    # 检查是否包含非数据库查询关键词
    for keyword in NON_DATABASE_KEYWORDS:
        if keyword in query:
            return False
    
    # 检查是否包含数据库查询关键词
    for keyword in DATABASE_QUERY_KEYWORDS:
        if keyword in query:
            return True
    
    return False


@register_function("query_database_with_b_model", QUERY_DATABASE_FUNCTION_DESC, ToolType.SYSTEM_CTL)
def query_database_with_b_model(conn, query: str):
    """
    数据库查询插件函数
    
    【重要】此函数会异步调用B模型，A模型可以立即返回提示消息，并在等待期间继续回答其他问题
    
    Args:
        conn: 连接对象
        query: 用户查询问题
        
    Returns:
        ActionResponse: 动作响应，立即返回提示消息，后台异步处理B模型查询
    """
    logger.bind(tag=TAG).info(f"开始异步调用B模型查询: {query}")
    
    try:
        # 获取B模型客户端
        client = get_b_model_client(conn)
        if not client:
            logger.bind(tag=TAG).error("无法获取B模型客户端")
            return ActionResponse(
                Action.REQLLM,
                "数据库查询服务暂时不可用，请稍后再试。",
                None
            )
        
        # 生成任务ID用于跟踪
        conn_id = id(conn)
        if conn_id not in _connection_tasks:
            _connection_tasks[conn_id] = {}
        
        task_id = str(uuid.uuid4().hex)
        
        # 启动异步任务调用B模型（不阻塞）
        loop = conn.loop
        
        # 创建异步任务
        task = asyncio.run_coroutine_threadsafe(
            call_b_model_async(conn, query, conversation_id=""),
            loop
        )
        
        # 保存任务引用
        _connection_tasks[conn_id][task_id] = task
        
        logger.bind(tag=TAG).info(f"已启动B模型异步查询任务: {task_id}, 查询内容: {query}")
        
        # 立即返回提示消息，让A模型可以继续对话
        # A模型会自然地回复这个消息，并可以继续回答用户的其他问题
        prompt_message = (
            "我正在查询相关信息，请稍等。"
            "在这个过程中，你还有什么其他需要帮助的吗？"
        )
        
        return ActionResponse(
            Action.REQLLM,
            prompt_message,
            None
        )
        
    except Exception as e:
        logger.bind(tag=TAG).error(f"启动B模型异步任务失败: {e}")
        return ActionResponse(
            Action.REQLLM,
            "查询过程中出现错误，请稍后再试。",
            None
        )


async def cleanup_connection_async(conn):
    """异步清理连接相关的资源"""
    conn_id = id(conn)
    
    # 取消所有待处理的任务
    if conn_id in _connection_tasks:
        for task_id, task in _connection_tasks[conn_id].items():
            if not task.done():
                task.cancel()
                try:
                    await asyncio.wait_for(task, timeout=1.0)
                except (asyncio.CancelledError, asyncio.TimeoutError):
                    pass
        del _connection_tasks[conn_id]
    
    # 关闭B模型客户端
    if conn_id in _connection_clients:
        client = _connection_clients[conn_id]
        try:
            await client.close()
        except Exception as e:
            logger.bind(tag=TAG).error(f"关闭B模型客户端时出错: {e}")
        del _connection_clients[conn_id]


def cleanup_connection(conn):
    """清理连接相关的资源（同步包装）"""
    conn_id = id(conn)
    
    # 取消所有待处理的任务
    if conn_id in _connection_tasks:
        for task_id, task in _connection_tasks[conn_id].items():
            if not task.done():
                task.cancel()
        del _connection_tasks[conn_id]
    
    # 关闭B模型客户端（异步关闭）
    if conn_id in _connection_clients:
        client = _connection_clients[conn_id]
        try:
            # 如果连接有事件循环，使用它来关闭
            if hasattr(conn, 'loop') and conn.loop:
                asyncio.run_coroutine_threadsafe(client.close(), conn.loop)
            else:
                # 如果没有事件循环，创建新的
                try:
                    loop = asyncio.get_event_loop()
                    if loop.is_running():
                        asyncio.run_coroutine_threadsafe(client.close(), loop)
                    else:
                        loop.run_until_complete(client.close())
                except RuntimeError:
                    # 如果没有事件循环，创建一个新的
                    asyncio.run(client.close())
        except Exception as e:
            logger.bind(tag=TAG).error(f"关闭B模型客户端时出错: {e}")
        del _connection_clients[conn_id]

