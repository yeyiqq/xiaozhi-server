# 快速连接指南

## 问题1：怎么通过WebSocket连接到服务器？

### 方法1：使用Python客户端示例（推荐）

```bash
# 安装依赖
pip install websocket-client requests

# 运行示例
python examples/client_example.py 192.168.1.177:7721 3B:87:FE:6C:93:F2 xiaozhi-client
```

### 方法2：使用测试页面

1. 打开 `test/test_page.html`
2. 填写服务器地址：`http://192.168.1.177:7721`
3. 填写设备ID：`3B:87:FE:6C:93:F2`
4. 填写客户端ID：`xiaozhi-client`
5. 点击"连接"按钮

### 方法3：手动连接

**步骤1：获取OTA配置**

```bash
curl -X POST http://192.168.1.177:7721/xiaozhi/ota/ \
  -H "Content-Type: application/json" \
  -H "Device-Id: 3B:87:FE:6C:93:F2" \
  -H "Client-Id: xiaozhi-client" \
  -d '{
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
      "mac": "3B:87:FE:6C:93:F2"
    },
    "flash_size": 0,
    "minimum_free_heap_size": 0,
    "mac_address": "3B:87:FE:6C:93:F2",
    "chip_model_name": "",
    "chip_info": { "model": 0, "cores": 0, "revision": 0, "features": 0 },
    "partition_table": [{ "label": "", "type": 0, "subtype": 0, "address": 0, "size": 0 }]
  }'
```

**响应：**

```json
{
  "websocket": {
    "url": "ws://192.168.1.177:7720/xiaozhi/v1/",
    "token": "Bearer token_string"
  }
}
```

**步骤2：建立WebSocket连接**

```python
import websocket
import json
import threading

# 从OTA响应中获取
ws_url = "ws://192.168.1.177:7720/xiaozhi/v1/"
device_id = "3B:87:FE:6C:93:F2"
client_id = "xiaozhi-client"
token = "Bearer token_string"

# 构建完整的WebSocket URL
full_url = f"{ws_url}?device-id={device_id}&client-id={client_id}&authorization={token}"

# 建立WebSocket连接
ws = websocket.WebSocketApp(
    full_url,
    on_message=lambda ws, msg: print(f"收到消息: {msg}"),
    on_error=lambda ws, error: print(f"错误: {error}"),
    on_close=lambda ws, code, msg: print("连接已关闭"),
    on_open=lambda ws: print("连接已建立")
)

# 在后台线程中运行
wst = threading.Thread(target=ws.run_forever)
wst.daemon = True
wst.start()
```

## 问题2：Device-Id和Client-Id怎么填，随便填吗，会出错吗？

### Device-Id（设备ID）

**填写要求：**
- ✅ **必需**：不能为空
- ✅ **可以自定义**：只要不是空字符串，可以使用任何字符串
- ✅ **建议格式**：MAC地址格式，如 `3B:87:FE:6C:93:F2`
- ✅ **也可以使用**：`device-001`、`my-device-123`、`PC-001` 等

**示例：**
- ✅ 正确：`3B:87:FE:6C:93:F2`、`device-001`、`my-device-123`、`PC-001`
- ❌ 错误：`""`（空字符串）、`None`（None值）

**会出错吗？**
- ❌ **如果为空**：
  - OTA接口会返回错误：`OTA请求设备ID为空，请确保请求头中包含 'Device-Id'`
  - WebSocket连接会被拒绝：`缺少device-id参数，请确保URL中包含device-id查询参数`
- ✅ **如果不为空**：可以正常连接

### Client-Id（客户端ID）

**填写要求：**
- ⚠️ **OTA接口：必需**（如果为空会报错）
- ⚠️ **WebSocket连接：可选**（如果为空不会报错）
- ✅ **可以自定义**：只要不是空字符串，可以使用任何字符串
- ✅ **建议格式**：有意义的字符串，如 `xiaozhi-client`、`web-client` 等

**示例：**
- ✅ 正确：`xiaozhi-client`、`web-client`、`mobile-app`、`PC-001`
- ❌ OTA接口错误：`""`（空字符串）
- ✅ WebSocket连接：可以为空（不会报错）

**会出错吗？**
- ❌ **OTA接口如果为空**：
  - 会返回错误：`OTA请求ClientID为空，请确保请求头中包含 'Client-Id'`
- ✅ **WebSocket连接如果为空**：
  - 连接仍然可以建立（不会报错）
- ⚠️ **如果与HTTP API请求不一致**：
  - HTTP API无法找到对应的WebSocket连接
  - 返回404错误：`未找到设备 XXX 的WebSocket连接，请确保设备已连接`

### 重要提示

1. **Device-Id和Client-Id必须与HTTP API请求一致**：
   - 如果WebSocket连接时使用 `device-id=3B:87:FE:6C:93:F2` 和 `client-id=xiaozhi-client`
   - 那么HTTP API请求时，也必须使用相同的 `Device-Id: 3B:87:FE:6C:93:F2` 和 `Client-Id: xiaozhi-client`
   - 否则HTTP API无法找到对应的WebSocket连接，会返回404错误

2. **可以随便填吗？**
   - ✅ **可以**：只要不是空字符串，可以使用任何字符串
   - ✅ **建议**：使用有意义的字符串，便于管理和调试
   - ✅ **推荐**：使用MAC地址作为Device-Id，使用客户端类型作为Client-Id

3. **会出错吗？**
   - ❌ **如果Device-Id为空**：会出错
   - ❌ **如果Client-Id为空（仅OTA接口）**：会出错
   - ❌ **如果与HTTP API请求不一致**：HTTP API会返回404错误
   - ✅ **如果不为空且一致**：不会出错

## 完整示例

### 示例1：使用MAC地址作为Device-Id

```python
# WebSocket连接
device_id = "3B:87:FE:6C:93:F2"  # MAC地址格式
client_id = "xiaozhi-client"      # 客户端类型

# HTTP API请求
headers = {
    "Device-Id": "3B:87:FE:6C:93:F2",  # 必须与WebSocket连接时使用的一致
    "Client-Id": "xiaozhi-client"      # 必须与WebSocket连接时使用的一致
}
```

### 示例2：使用设备名称作为Device-Id

```python
# WebSocket连接
device_id = "PC-001"           # 设备名称
client_id = "web-client"       # 客户端类型

# HTTP API请求
headers = {
    "Device-Id": "PC-001",      # 必须与WebSocket连接时使用的一致
    "Client-Id": "web-client"   # 必须与WebSocket连接时使用的一致
}
```

### 示例3：使用自定义字符串

```python
# WebSocket连接
device_id = "my-device-123"    # 自定义字符串
client_id = "mobile-app"       # 客户端类型

# HTTP API请求
headers = {
    "Device-Id": "my-device-123",  # 必须与WebSocket连接时使用的一致
    "Client-Id": "mobile-app"      # 必须与WebSocket连接时使用的一致
}
```

## 常见错误

### 错误1：Device-Id为空

**错误信息：** `OTA请求设备ID为空，请确保请求头中包含 'Device-Id'`

**解决方法：** 提供非空的Device-Id

### 错误2：Client-Id为空（OTA接口）

**错误信息：** `OTA请求ClientID为空，请确保请求头中包含 'Client-Id'`

**解决方法：** 提供非空的Client-Id

### 错误3：HTTP API返回404错误

**错误信息：** `未找到设备 XXX 的WebSocket连接，请确保设备已连接`

**解决方法：** 
1. 检查设备是否已通过WebSocket连接
2. 检查Device-Id和Client-Id是否与WebSocket连接时使用的一致
3. 查看服务器日志，确认当前活动的设备ID

## 相关文档

- [WebSocket连接指南](websocket_connection_guide.md)
- [Device-Id和Client-Id填写指南](device_id_client_id_guide.md)
- [API快速开始](api_quick_start.md)
