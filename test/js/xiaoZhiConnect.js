import { otaStatusStyle } from './document.js';
import { log } from './utils/logger.js';

// WebSocket 连接
export async function webSocketConnect(otaUrl, config) {

    if (!validateConfig(config)) {
        return;
    }

    // 发送OTA请求并获取返回的websocket信息
    const otaResult = await sendOTA(otaUrl, config);
    if (!otaResult) {
        log('无法从OTA服务器获取信息', 'error');
        return;
    }

    // 从OTA响应中提取websocket信息
    const { websocket } = otaResult;
    if (!websocket || !websocket.url) {
        log('OTA响应中缺少websocket信息', 'error');
        return;
    }

    // 使用OTA返回的websocket URL
    let connUrl = new URL(websocket.url);

    // 添加token参数（从OTA响应中获取）
    if (websocket.token) {
        if (websocket.token.startsWith("Bearer ")) {
            connUrl.searchParams.append('authorization', websocket.token);
        } else {
            connUrl.searchParams.append('authorization', 'Bearer ' + websocket.token);
        }
    }

    // 添加认证参数（保持原有逻辑）
    connUrl.searchParams.append('device-id', config.deviceId);
    connUrl.searchParams.append('client-id', config.clientId);

    const wsurl = connUrl.toString()

    log(`正在连接: ${wsurl}`, 'info');

    if (wsurl) {
        document.getElementById('serverUrl').value = wsurl;
    }

    // 创建WebSocket连接
    const ws = new WebSocket(connUrl.toString());
    
    // 设置连接超时（20秒）
    const connectionTimeout = setTimeout(() => {
        if (ws.readyState === WebSocket.CONNECTING) {
            log('WebSocket连接超时（20秒），请检查：\n' +
                '1. 服务器是否已启动\n' +
                '2. 网络连接是否正常\n' +
                '3. 防火墙是否阻止了连接\n' +
                '4. 服务器地址和端口是否正确', 'error');
            ws.close();
        }
    }, 20000);
    
    // 连接成功后清除超时
    ws.addEventListener('open', () => {
        clearTimeout(connectionTimeout);
    });
    
    // 连接失败后清除超时
    ws.addEventListener('error', () => {
        clearTimeout(connectionTimeout);
    });
    
    // 连接关闭后清除超时
    ws.addEventListener('close', () => {
        clearTimeout(connectionTimeout);
    });
    
    return ws;
}

// 验证配置
function validateConfig(config) {
    if (!config.deviceMac || !config.deviceMac.trim()) {
        log('设备MAC地址不能为空', 'error');
        return false;
    }
    if (!config.clientId || !config.clientId.trim()) {
        log('客户端ID不能为空', 'error');
        return false;
    }
    if (!config.deviceId || !config.deviceId.trim()) {
        log('设备ID不能为空', 'error');
        return false;
    }
    return true;
}

// 判断wsUrl路径是否存在错误
function validateWsUrl(wsUrl) {
    if (wsUrl === '') return false;
    // 检查URL格式
    if (!wsUrl.startsWith('ws://') && !wsUrl.startsWith('wss://')) {
        log('URL格式错误，必须以ws://或wss://开头', 'error');
        return false;
    }
    return true
}


// OTA发送请求，验证状态，并返回响应数据
async function sendOTA(otaUrl, config) {
    try {
        // 验证配置
        if (!config.deviceId || !config.deviceId.trim()) {
            throw new Error('设备ID不能为空，请填写设备MAC地址');
        }
        if (!config.clientId || !config.clientId.trim()) {
            throw new Error('客户端ID不能为空');
        }
        
        log(`正在连接OTA服务器: ${otaUrl}`, 'info');
        log(`设备ID: ${config.deviceId}, 客户端ID: ${config.clientId}`, 'info');
        
        const res = await fetch(otaUrl, {
            method: 'POST',
            headers: {
                'Content-Type': 'application/json',
                'Device-Id': config.deviceId.trim(),
                'Client-Id': config.clientId.trim()
            },
            body: JSON.stringify({
                version: 0,
                uuid: '',
                application: {
                    name: 'xiaozhi-web-test',
                    version: '1.0.0',
                    compile_time: '2025-04-16 10:00:00',
                    idf_version: '4.4.3',
                    elf_sha256: '1234567890abcdef1234567890abcdef1234567890abcdef'
                },
                ota: { label: 'xiaozhi-web-test' },
                board: {
                    type: 'xiaozhi-web-test',
                    ssid: 'xiaozhi-web-test',
                    rssi: 0,
                    channel: 0,
                    ip: '192.168.1.1',
                    mac: config.deviceMac
                },
                flash_size: 0,
                minimum_free_heap_size: 0,
                mac_address: config.deviceMac,
                chip_model_name: '',
                chip_info: { model: 0, cores: 0, revision: 0, features: 0 },
                partition_table: [{ label: '', type: 0, subtype: 0, address: 0, size: 0 }]
            })
        });

        if (!res.ok) {
            const errorText = await res.text();
            throw new Error(`HTTP ${res.status} ${res.statusText}: ${errorText}`);
        }

        const result = await res.json();
        log(`OTA服务器响应成功: ${JSON.stringify(result)}`, 'success');
        otaStatusStyle(true)
        return result; // 返回完整的响应数据
    } catch (err) {
        otaStatusStyle(false)
        let errorMessage = '无法连接OTA服务器';
        
        if (err.name === 'TypeError' && err.message.includes('Failed to fetch')) {
            // 网络错误
            errorMessage = `网络连接失败: ${otaUrl}\n` +
                          `可能的原因：\n` +
                          `1. 服务器未启动或IP地址不正确\n` +
                          `2. 端口被防火墙阻止（需要开放8003端口）\n` +
                          `3. 服务器地址应为：http://服务器IP:8003/xiaozhi/ota/\n` +
                          `   例如：http://192.168.1.10:8003/xiaozhi/ota/`;
        } else if (err.message) {
            errorMessage = `OTA请求失败: ${err.message}`;
        } else {
            errorMessage = `OTA请求失败: ${err}`;
        }
        
        log(errorMessage, 'error');
        log(`详细错误信息: ${err.stack || err}`, 'error');
        return null; // 失败返回null
    }
}