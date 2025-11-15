# 小智服务器 HTTP REST API 快速开始

## 概述

本文档提供HTTP REST API接口的快速使用指南，用于向xiaozhi-server发送文字和语音数据。

## 重要提示

⚠️ **设备必须先通过WebSocket连接到服务器**，然后才能通过HTTP API接收消息。

## 前置步骤：WebSocket连接

在使用HTTP API之前，设备必须先通过WebSocket连接到服务器。

### Device-Id 和 Client-Id 填写说明

**Device-Id（设备ID）：**
- ✅ **必需**：不能为空，否则WebSocket连接会被拒绝
- 建议格式：MAC地址格式，如 `3B:87:FE:6C:93:F2`
- 可以自定义：只要不是空字符串，可以使用任何字符串
- 必须与HTTP API请求一致

**Client-Id（客户端ID）：**
- ⚠️ **可选**：可以为空，但建议填写
- 建议格式：有意义的字符串，如 `xiaozhi-client`、`web-client` 等
- 必须与HTTP API请求一致（如果提供了）

**重要：** Device-Id和Client-Id必须与WebSocket连接时使用的一致，否则HTTP API无法找到对应的WebSocket连接。

### WebSocket连接步骤

1. **获取OTA配置**：通过OTA接口获取WebSocket URL和token
2. **建立WebSocket连接**：使用获取的URL建立连接，URL中包含device-id和client-id

详细步骤请参考：[WebSocket连接指南](websocket_connection_guide.md)

**快速示例：**

```python
# 使用examples/client_example.py连接
python examples/client_example.py 192.168.1.177 7721 3B:87:FE:6C:93:F2 xiaozhi-client
```

## API接口

### 1. 发送文字消息

**接口地址：** `POST http://服务器IP:端口/api/chat/text`

**请求头：**
```
Content-Type: application/json
Device-Id: 设备ID（如MAC地址，必须与WebSocket连接时使用的一致）
Client-Id: 客户端ID（必须与WebSocket连接时使用的一致，如果提供了）
```

**重要提示：**
- `Device-Id`：**必需**，必须与WebSocket连接时使用的device-id一致
- `Client-Id`：**可选**，如果WebSocket连接时提供了，这里也必须提供相同的值
- 如果Device-Id或Client-Id不匹配，HTTP API会返回404错误

**请求体：**
```json
{
  "text": "用户输入的文本内容",
  "speaker": "说话人名称（可选）"
}
```

**响应：**
```json
{
  "success": true,
  "message": "文字消息已发送"
}
```

**curl示例：**
```bash
curl -X POST http://192.168.1.177:7721/api/chat/text \
  -H "Content-Type: application/json" \
  -H "Device-Id: 3B:87:FE:6C:93:F2" \
  -H "Client-Id: xiaozhi-client" \
  -d '{"text": "请打开灯"}'
```

**Python示例：**
```python
import requests

url = "http://192.168.1.177:7721/api/chat/text"
headers = {
    "Content-Type": "application/json",
    "Device-Id": "3B:87:FE:6C:93:F2",
    "Client-Id": "xiaozhi-client"
}
data = {
    "text": "请打开灯"
}

response = requests.post(url, headers=headers, json=data)
print(response.json())
```

### 2. 发送语音消息

**接口地址：** `POST http://服务器IP:端口/api/chat/audio`

**请求头：**
```
Content-Type: application/octet-stream 或 application/json
Device-Id: 设备ID（如MAC地址）
Client-Id: 客户端ID
```

**请求体：**
- **方式1（推荐）：** 直接发送音频数据（二进制），Content-Type为`application/octet-stream`
- **方式2：** JSON格式，base64编码的音频数据

**音频格式要求：**
- 格式：PCM（16位，单声道）
- 采样率：16000 Hz
- 编码：Linear PCM

**响应：**
```json
{
  "success": true,
  "message": "语音消息已发送",
  "audio_length": 音频数据长度（字节）
}
```

**curl示例（二进制格式）：**
```bash
curl -X POST http://192.168.1.177:7721/api/chat/audio \
  -H "Content-Type: application/octet-stream" \
  -H "Device-Id: 3B:87:FE:6C:93:F2" \
  -H "Client-Id: xiaozhi-client" \
  --data-binary @audio.pcm
```

**Python示例（二进制格式）：**
```python
import requests

url = "http://192.168.1.177:7721/api/chat/audio"
headers = {
    "Content-Type": "application/octet-stream",
    "Device-Id": "3B:87:FE:6C:93:F2",
    "Client-Id": "xiaozhi-client"
}

with open("audio.pcm", "rb") as f:
    audio_data = f.read()

response = requests.post(url, headers=headers, data=audio_data)
print(response.json())
```

## 错误码说明

- **400 Bad Request**：缺少必需的参数或格式错误
- **404 Not Found**：未找到对应的WebSocket连接（设备未连接）
- **500 Internal Server Error**：服务器内部错误

## 完整示例代码

见 `examples/http_api_client.py`

## 更多信息

详细API文档请参考：`docs/api_rest_guide.md`
