# 修复 WebSocket HTTP 403 错误

## 问题描述
网格工具连接 Lighter WebSocket 时出现 `server rejected WebSocket connection: HTTP 403` 错误。

## 已实施的修复

### 1. 添加 HTTP 头 ✅
在 WebSocket 连接时添加必要的 HTTP 头：
- `Origin`: 从 WebSocket URL 中提取，设置为 `wss://mainnet.zklighter.elliot.ai`
- `User-Agent`: 设置为 `lighter-python-client/1.0`

这些头信息可以帮助服务器识别客户端来源，避免因 Origin 校验导致的 403 错误。

### 2. 改进错误处理 ✅
- 专门捕获 `InvalidStatusCode` 异常（包括 HTTP 403）
- 提供详细的错误信息和排查建议
- 延长 403 错误的重试间隔（最多 60 秒）

### 3. 代码位置
修复位置：`core/adapters/exchanges/adapters/lighter_websocket.py`

## 可能的原因和解决方案

### 原因 1: Origin 校验失败 ✅ 已修复
**问题**：服务器检查 Origin 头，如果不符合要求会返回 403。

**解决方案**：
- ✅ 已在代码中添加 `Origin` 头
- 从 WebSocket URL 自动提取正确的 Origin

### 原因 2: API Key 权限不足
**问题**：API Key 可能没有 WebSocket 订阅权限。

**检查方法**：
```bash
python3 tools/verify_lighter_apikey.py
```

**解决方案**：
1. 登录 Lighter 交易所网站 (https://app.lighter.xyz)
2. 检查 API Key 权限设置
3. 确保 API Key 有 WebSocket 订阅权限
4. 如果权限不足，重新创建 API Key

### 原因 3: Account Index 配置错误
**问题**：`account_index` 配置不正确。

**检查方法**：
```bash
# 使用 L1 钱包地址查询
python3 tools/query_account_simple.py

# 或使用 API Key 查询
python3 tools/query_account_with_apikey.py
```

**解决方案**：
- 在 `config/exchanges/lighter_config.yaml` 中设置正确的 `account_index`

### 原因 4: API Key Index 配置错误
**问题**：`api_key_index` 配置不正确。

**检查方法**：
```bash
python3 tools/find_api_key_index.py
```

**解决方案**：
- 在 `config/exchanges/lighter_config.yaml` 中设置正确的 `api_key_index`

### 原因 5: 网络或防火墙限制
**问题**：网络防火墙或代理阻止了 WebSocket 连接。

**解决方案**：
1. 检查网络连接
2. 检查防火墙设置
3. 尝试从不同的网络环境连接

## 验证修复

### 1. 运行诊断工具
```bash
python3 tools/diagnose_lighter_websocket.py
```

### 2. 运行网格交易
```bash
python3 run_grid_trading.py config/grid/lighter-long-perp-eth.yaml
```

### 3. 查看日志
- WebSocket 相关日志在 `logs/ExchangeAdapter.log`
- 如果仍然出现 403 错误，日志会提供详细的排查建议

## 备用方案

如果 WebSocket 连接仍然失败，系统会自动启用 REST API 轮询作为备用：
- ✅ 订单监控：使用 REST API 轮询订单状态
- ✅ 持仓监控：使用 REST API 轮询持仓数据
- ✅ 价格监控：使用 REST API 轮询价格数据

虽然 REST API 轮询不如 WebSocket 实时，但可以确保网格交易系统正常运行。

## 注意事项

1. **自动重连**：系统会自动重连，最多尝试 10 次
2. **错误日志**：所有错误都会记录在 `logs/ExchangeAdapter.log`
3. **不影响交易**：即使 WebSocket 失败，REST API 备用方案可以确保交易正常进行

## 最新修复日期
2025-01-XX

## 相关文件
- `core/adapters/exchanges/adapters/lighter_websocket.py` - WebSocket 连接逻辑
- `tools/diagnose_lighter_websocket.py` - 诊断工具
- `tools/verify_lighter_apikey.py` - API Key 验证工具
- `config/exchanges/lighter_config.yaml` - Lighter 配置文件

