import json
from core.handle.helloHandle import checkWakeupWords
from core.handle.sendAudioHandle import send_stt_message
from core.utils.util import remove_punctuation_and_length

TAG = __name__


async def handle_user_intent(conn, text):
    """
    处理用户意图 - 仅保留退出命令和唤醒词检查
    删除LLM意图识别，直接使用主LLM的路由标记
    """
    conn.logger.bind(tag=TAG).info(f"开始处理用户消息: {text[:50]}...")
    
    # 预处理输入文本，处理可能的JSON格式
    try:
        if text.strip().startswith('{') and text.strip().endswith('}'):
            parsed_data = json.loads(text)
            if isinstance(parsed_data, dict) and "content" in parsed_data:
                text = parsed_data["content"]  # 提取content用于检查
                conn.current_speaker = parsed_data.get("speaker")  # 保留说话人信息
                conn.logger.bind(tag=TAG).debug(f"解析到说话人信息: {conn.current_speaker}")
    except (json.JSONDecodeError, TypeError):
        pass

    # 检查是否有明确的退出命令
    _, filtered_text = remove_punctuation_and_length(text)
    if await check_direct_exit(conn, filtered_text):
        conn.logger.bind(tag=TAG).info("检测到退出命令，处理完成")
        return True

    # 检查是否是唤醒词
    if await checkWakeupWords(conn, filtered_text):
        conn.logger.bind(tag=TAG).info("检测到唤醒词，处理完成")
        return True

    # 删除LLM意图识别，直接返回False，交由主LLM处理
    # 主LLM会通过路由标记（【路由：chat】/【路由：agent】）来判断意图
    conn.logger.bind(tag=TAG).info("跳过意图识别，交由主LLM处理（使用路由标记）")
    return False


async def check_direct_exit(conn, text):
    """检查是否有明确的退出命令"""
    _, text = remove_punctuation_and_length(text)
    cmd_exit = conn.cmd_exit
    for cmd in cmd_exit:
        if text == cmd:
            conn.logger.bind(tag=TAG).info(f"识别到明确的退出命令: {text}")
            await send_stt_message(conn, text)
            await conn.close()
            return True
    return False


# 已删除LLM意图识别相关函数，直接使用主LLM的路由标记
# - analyze_intent_with_llm: 已删除
# - process_intent_result: 已删除
# - speak_txt: 已删除（不再需要）
