# Lighter WebSocket 订阅失败排查指南

## 问题现象
网格工具在启动时，WebSocket 订阅失败，错误信息可能包括：
- `❌ 订单更新流订阅失败`
- `SignerClient未初始化`
- `HTTP 403` 连接错误

## 可能原因和解决方案

### 1. WebSocket URL 未配置 ✅ 已修复
**问题**：配置文件中 WebSocket URL 未正确读取

**解决方案**：
- ✅ 已在 `lighter.py` 的 `_convert_config_to_dict` 方法中添加了 WebSocket URL 加载逻辑
- 配置文件中的 `ws_mainnet_url` 和 `ws_testnet_url` 现在会被正确读取

### 2. SignerClient 未初始化
**问题**：API Key 配置错误或 SignerClient 初始化失败

**检查方法**：
```bash
python3 tools/verify_lighter_apikey.py
```

**解决方案**：
- 检查 `config/exchanges/lighter_config.yaml` 中的配置：
  - `api_key_private_key`: 必须包含 `0x` 前缀
  - `account_index`: 不能为 0
  - `api_key_index`: 建议明确指定

### 3. Account Index 未设置
**问题**：`account_index` 为 0 或未配置

**检查方法**：
```bash
python3 tools/query_account_simple.py  # 使用 L1 钱包地址查询
# 或
python3 tools/query_account_with_apikey.py  # 使用 API Key 查询
```

**解决方案**：
- 在配置文件中正确设置 `account_index`

### 4. 认证 Token 生成失败
**问题**：SignerClient 无法生成有效的认证 token

**检查方法**：
```bash
python3 tools/diagnose_lighter_websocket.py
```

**解决方案**：
- 确保 API Key 配置正确
- 检查网络连接
- 验证 API Key 是否有效（使用 `verify_lighter_apikey.py`）

### 5. WebSocket 连接被拒绝 (HTTP 403)
**问题**：直接连接 WebSocket 被拒绝

**原因**：
- Lighter 的 WebSocket 需要先建立连接，然后发送认证订阅消息
- 直接连接可能被拒绝，需要通过 SDK 或正确的连接流程

**解决方案**：
- ✅ 代码已实现正确的连接流程：
  1. 先建立 WebSocket 连接
  2. 生成认证 token
  3. 发送订阅消息（包含 auth token）
- 如果仍然失败，检查：
  - 网络连接是否正常
  - 防火墙是否阻止 WebSocket 连接
  - API Key 是否有 WebSocket 订阅权限

### 6. 配置文件路径问题
**问题**：无法找到 `lighter_config.yaml` 文件

**检查方法**：
```bash
ls -la config/exchanges/lighter_config.yaml
```

**解决方案**：
- 确保配置文件存在于 `config/exchanges/lighter_config.yaml`
- 检查文件权限

## 诊断工具

### 1. 验证 API Key
```bash
python3 tools/verify_lighter_apikey.py
```

### 2. 诊断 WebSocket 订阅
```bash
python3 tools/diagnose_lighter_websocket.py
```

### 3. 查询 Account Index
```bash
# 使用 L1 钱包地址
python3 tools/query_account_simple.py

# 使用 API Key
python3 tools/query_account_with_apikey.py
```

## 常见错误和解决方案

### 错误 1: `SignerClient未初始化`
**原因**：API Key 配置错误或未配置

**解决**：
1. 检查 `lighter_config.yaml` 中的 `api_key_private_key`
2. 确保包含 `0x` 前缀
3. 运行 `verify_lighter_apikey.py` 验证

### 错误 2: `account_index 未配置或为 0`
**原因**：Account Index 未正确设置

**解决**：
1. 使用工具查询 Account Index
2. 在配置文件中设置正确的值

### 错误 3: `HTTP 403`
**原因**：WebSocket 连接被拒绝

**解决**：
1. 检查网络连接
2. 验证 API Key 权限
3. 确保使用正确的连接流程（代码已实现）

### 错误 4: `生成认证token失败`
**原因**：SignerClient 初始化失败或 API Key 无效

**解决**：
1. 重新验证 API Key
2. 检查网络连接
3. 确认 API Key 未过期

## 配置示例

```yaml
api_config:
  mainnet_url: "https://mainnet.zklighter.elliot.ai"
  ws_mainnet_url: "wss://mainnet.zklighter.elliot.ai/stream"  # ✅ 必须配置
  testnet: false
  auth:
    api_key_private_key: "0x..."  # ✅ 必须包含 0x 前缀
    account_index: 418134         # ✅ 不能为 0
    api_key_index: 9              # ✅ 建议明确指定
```

## 验证步骤

1. **验证 API Key**：
   ```bash
   python3 tools/verify_lighter_apikey.py
   ```

2. **诊断 WebSocket**：
   ```bash
   python3 tools/diagnose_lighter_websocket.py
   ```

3. **运行网格交易**：
   ```bash
   python3 run_grid_trading.py config/grid/lighter-long-perp-eth.yaml
   ```

## 注意事项

1. **WebSocket 订阅是异步的**：即使订阅失败，系统会自动启用 REST API 轮询作为备用
2. **日志位置**：WebSocket 相关日志在 `logs/ExchangeAdapter.log`
3. **重连机制**：系统会自动重连，最多尝试 10 次
4. **频率限制**：已实现每分钟 40 个订单的限制（仅 Lighter）

## 最新修复

✅ **已修复 WebSocket URL 加载问题**（2025-01-XX）
- 在 `lighter.py` 的 `_convert_config_to_dict` 方法中添加了 WebSocket URL 加载逻辑
- 现在会正确从配置文件读取 `ws_mainnet_url` 和 `ws_testnet_url`

