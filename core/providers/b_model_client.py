"""
B模型API客户端 - 用于异步调用外部B模型API进行数据库查询
"""
import json
import asyncio
import httpx
from typing import Optional, Dict, Any
from config.logger import setup_logging

TAG = __name__
logger = setup_logging()


class BModelClient:
    """B模型API客户端"""
    
    def __init__(self, api_url: str, api_token: str, timeout: int = 180):
        """
        初始化B模型客户端
        
        Args:
            api_url: B模型API地址，例如 http://192.168.1.177:1919/gateway
            api_token: API认证token，例如 Bearer app-HJnrkEWlawBrLbIsVtVI5dJe
            timeout: 请求超时时间（秒），默认180秒（3分钟），可根据B模型处理时间调整
        """
        self.api_url = api_url.rstrip('/')
        self.api_token = api_token
        self.timeout = timeout
        # 使用httpx.Timeout对象，分别设置连接超时和读取超时
        # connect: 连接超时（10秒）
        # read: 读取超时（使用配置的timeout值，因为B模型可能需要较长时间处理）
        # write: 写入超时（10秒）
        # pool: 连接池超时（10秒）
        timeout_config = httpx.Timeout(
            connect=10.0,  # 连接超时10秒
            read=float(timeout),  # 读取超时使用配置值（默认180秒）
            write=10.0,  # 写入超时10秒
            pool=10.0  # 连接池超时10秒
        )
        self.client = httpx.AsyncClient(timeout=timeout_config)
    
    async def query(self, query: str, conversation_id: str = "", user: str = "xiaozhi-user") -> Optional[Dict[str, Any]]:
        """
        调用B模型API进行查询
        
        Args:
            query: 查询问题（只传递查询问题本身，不包含对话历史）
            conversation_id: 会话ID，用于保持上下文（如果B模型API会根据conversation_id加载历史，可能导致请求过大）
            user: 用户标识
            
        Returns:
            API响应结果，包含answer字段
        """
        try:
            headers = {
                "Authorization": self.api_token,
                "Accept": "application/json",
                "Content-Type": "application/json"
            }
            
            # 【重要】只传递查询问题本身，不传递对话历史，避免文本过大
            # inputs字段保持为空，避免传递过多上下文导致API报错
            # 【优化】如果query本身太长，进行截断（保留核心查询内容）
            MAX_QUERY_LENGTH = 5000  # 限制query最大长度为5000字符
            if len(query) > MAX_QUERY_LENGTH:
                logger.bind(tag=TAG).warning(
                    f"查询问题过长: {len(query)} 字符，截断到 {MAX_QUERY_LENGTH} 字符"
                )
                query = query[:MAX_QUERY_LENGTH] + "...（查询内容已截断）"
            
            # 【优化】如果B模型API会根据conversation_id加载历史导致请求过大
            # 可以尝试不传递conversation_id，或者传递空字符串
            # 但这里保持原样，因为可能需要conversation_id来保持上下文
            
            payload = {
                "inputs": {},  # 保持为空，不传递对话历史
                "query": query,  # 只传递查询问题本身（已截断）
                "response_mode": "blocking",
                "conversation_id": "",  # 【优化】传递空字符串，避免B模型API加载历史导致请求过大
                "user": user
            }
            
            # 检查payload大小（估算）
            payload_str = json.dumps(payload, ensure_ascii=False)
            payload_size_mb = len(payload_str.encode('utf-8')) / (1024 * 1024)
            
            if payload_size_mb > 0.9:  # 如果接近1MB限制，警告
                logger.bind(tag=TAG).warning(
                    f"B模型请求payload较大: {payload_size_mb:.2f} MB，查询内容: {query[:100]}..."
                )
            
            logger.bind(tag=TAG).info(f"调用B模型API: {query[:50]}... (payload大小: {payload_size_mb:.2f} MB)")
            
            response = await self.client.post(
                self.api_url,
                headers=headers,
                json=payload
            )
            
            if response.status_code == 200:
                result = response.json()
                logger.bind(tag=TAG).info(f"B模型API调用成功")
                return result
            else:
                # 尝试解析错误响应
                try:
                    error_result = response.json()
                    error_msg = error_result.get("message", "")
                    # 检查是否是请求大小超限的错误
                    if "size is too large" in error_msg or "max size" in error_msg:
                        logger.bind(tag=TAG).error(
                            f"B模型API请求大小超限: {error_msg}\n"
                            f"提示：B模型API限制为1MB，但实际请求为2.29MB。\n"
                            f"可能原因：B模型API根据conversation_id加载了对话历史。\n"
                            f"解决方案：1) 联系B模型API提供方增加限制到10MB；2) 确保conversation_id为空，避免加载历史"
                        )
                    logger.bind(tag=TAG).error(f"B模型API调用失败: {response.status_code} - {error_result}")
                    # 返回错误信息，让调用方处理
                    return error_result
                except:
                    logger.bind(tag=TAG).error(f"B模型API调用失败: {response.status_code} - {response.text}")
                    return {"error": f"API调用失败: {response.status_code}"}
                
        except httpx.TimeoutException as e:
            logger.bind(tag=TAG).error(
                f"B模型API调用超时（超时时间: {self.timeout}秒）: {e}\n"
                f"提示：B模型处理时间超过了{self.timeout}秒。\n"
                f"解决方案：1) 增加config.yaml中b_model.timeout的值；2) 检查B模型API服务是否正常；3) 优化查询条件"
            )
            return {"error": f"请求超时（{self.timeout}秒），请稍后再试或检查B模型服务状态"}
        except Exception as e:
            logger.bind(tag=TAG).error(f"B模型API调用异常: {e}")
            import traceback
            logger.bind(tag=TAG).debug(f"异常详情: {traceback.format_exc()}")
            return None
    
    async def close(self):
        """关闭客户端"""
        await self.client.aclose()

