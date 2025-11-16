#!/usr/bin/env python3
"""
Lighter WebSocket 订阅诊断工具

检查可能导致 WebSocket 订阅失败的原因
"""

import sys
import yaml
import asyncio
from pathlib import Path

project_root = Path(__file__).parent.parent
sys.path.insert(0, str(project_root))

try:
    import lighter
    LIGHTER_AVAILABLE = True
except ImportError:
    print("❌ Lighter SDK 未安装")
    sys.exit(1)

try:
    import websockets
    WEBSOCKETS_AVAILABLE = True
except ImportError:
    print("❌ websockets 库未安装")
    sys.exit(1)


async def diagnose_websocket_subscription():
    """诊断 WebSocket 订阅问题"""
    print("=" * 80)
    print("🔍 Lighter WebSocket 订阅诊断工具")
    print("=" * 80)
    print()

    # 1. 读取配置文件
    config_path = project_root / "config/exchanges/lighter_config.yaml"
    if not config_path.exists():
        print(f"❌ 配置文件不存在: {config_path}")
        return False

    print(f"📋 读取配置文件: {config_path}")
    with open(config_path, 'r', encoding='utf-8') as f:
        config = yaml.safe_load(f)

    api_config = config.get('api_config', {})
    testnet = api_config.get('testnet', False)
    auth = api_config.get('auth', {})

    base_url = api_config.get('testnet_url' if testnet else 'mainnet_url')
    # 尝试多种可能的键名
    if testnet:
        ws_url = api_config.get('ws_testnet_url') or api_config.get('testnet_ws_url')
    else:
        ws_url = api_config.get('ws_mainnet_url') or api_config.get('mainnet_ws_url')
    api_key_private_key = auth.get('api_key_private_key', '').strip()
    account_index = auth.get('account_index', 0)
    api_key_index = auth.get('api_key_index', 0)

    print(f"\n📝 配置信息:")
    print(f"   - 网络: {'测试网' if testnet else '主网'}")
    print(f"   - BASE_URL: {base_url}")
    print(f"   - WebSocket URL: {ws_url}")
    print(f"   - Account Index: {account_index}")
    print(f"   - API Key Index: {api_key_index}")
    print(f"   - API Key Private Key: {api_key_private_key[:20] if api_key_private_key else '未配置'}...")

    # 2. 检查必要配置
    print(f"\n🔍 检查配置完整性:")
    issues = []

    if not api_key_private_key:
        issues.append("❌ API Key Private Key 未配置")
    else:
        if not api_key_private_key.startswith('0x'):
            api_key_private_key = '0x' + api_key_private_key
            print("   ⚠️  API Key Private Key 缺少 '0x' 前缀，已自动添加")
        print("   ✅ API Key Private Key 已配置")

    if not account_index or account_index == 0:
        issues.append("❌ Account Index 未配置或为 0")
    else:
        print(f"   ✅ Account Index 已配置: {account_index}")

    if not api_key_index:
        print("   ⚠️  API Key Index 未配置，使用默认值 0")
    else:
        print(f"   ✅ API Key Index 已配置: {api_key_index}")

    if not ws_url:
        issues.append("❌ WebSocket URL 未配置")
    else:
        print(f"   ✅ WebSocket URL 已配置: {ws_url}")

    if issues:
        print(f"\n❌ 发现配置问题:")
        for issue in issues:
            print(f"   {issue}")
        return False

    # 3. 检查 SignerClient 初始化
    print(f"\n🔐 检查 SignerClient 初始化:")
    try:
        signer_client = lighter.SignerClient(
            url=base_url,
            private_key=api_key_private_key,
            account_index=account_index,
            api_key_index=api_key_index,
        )
        err = signer_client.check_client()
        if err:
            print(f"   ❌ SignerClient 检查失败: {err}")
            return False
        print("   ✅ SignerClient 初始化成功")
    except Exception as e:
        print(f"   ❌ SignerClient 初始化失败: {e}")
        return False

    # 4. 检查认证 token 生成
    print(f"\n🎫 检查认证 Token 生成:")
    try:
        auth_token, err = signer_client.create_auth_token_with_expiry(
            lighter.SignerClient.DEFAULT_10_MIN_AUTH_EXPIRY
        )
        if err:
            print(f"   ❌ 生成认证 token 失败: {err}")
            return False
        print(f"   ✅ 认证 token 生成成功: {auth_token[:50]}...")
    except Exception as e:
        print(f"   ❌ 生成认证 token 失败: {e}")
        return False

    # 5. 检查 WebSocket 连接
    print(f"\n🔗 检查 WebSocket 连接:")
    try:
        async with websockets.connect(
            ws_url,
            ping_interval=None,
            ping_timeout=20,
            close_timeout=10
        ) as ws:
            print(f"   ✅ WebSocket 连接成功: {ws_url}")

            # 6. 测试订阅消息
            print(f"\n📨 测试订阅消息:")
            subscribe_msg = {
                "type": "subscribe",
                "channel": f"account_all_orders/{account_index}",
                "auth": auth_token
            }
            await ws.send(json.dumps(subscribe_msg))
            print(f"   ✅ 已发送订阅请求: account_all_orders/{account_index}")

            # 等待响应
            try:
                response = await asyncio.wait_for(ws.recv(), timeout=5)
                response_data = json.loads(response)
                print(f"   ✅ 收到服务器响应: {response_data.get('type', 'unknown')}")
                if response_data.get('type') == 'error':
                    print(f"   ❌ 服务器返回错误: {response_data}")
                    return False
            except asyncio.TimeoutError:
                print("   ⚠️  5秒内未收到响应（可能正常，服务器可能不发送确认消息）")

            print(f"\n✅ 所有检查通过！WebSocket 订阅应该可以正常工作")
            return True

    except websockets.exceptions.InvalidURI:
        print(f"   ❌ 无效的 WebSocket URL: {ws_url}")
        return False
    except websockets.exceptions.ConnectionClosed:
        print(f"   ❌ 连接被关闭")
        return False
    except websockets.exceptions.InvalidStatusCode as e:
        print(f"   ❌ 连接失败: HTTP {e.status_code}")
        return False
    except asyncio.TimeoutError:
        print(f"   ❌ 连接超时")
        return False
    except Exception as e:
        print(f"   ❌ 连接失败: {e}")
        import traceback
        print(f"   错误堆栈:\n{traceback.format_exc()}")
        return False


if __name__ == "__main__":
    import json
    success = asyncio.run(diagnose_websocket_subscription())
    sys.exit(0 if success else 1)

