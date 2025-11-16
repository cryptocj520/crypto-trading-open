#!/usr/bin/env python3
"""
验证 Lighter API Key 配置

直接使用配置文件中的信息验证 API Key 是否有效
"""

import asyncio
import sys
import yaml
from pathlib import Path

project_root = Path(__file__).parent.parent
sys.path.insert(0, str(project_root))

try:
    import lighter
    LIGHTER_AVAILABLE = True
except ImportError:
    print("❌ Lighter SDK 未安装")
    print("请运行: pip install git+https://github.com/elliottech/lighter-python.git")
    sys.exit(1)


async def verify_api_key(config_path="config/exchanges/lighter_config.yaml"):
    """验证配置文件中的 API Key"""
    
    print("=" * 70)
    print("🔍 Lighter API Key 验证工具")
    print("=" * 70)
    
    # 读取配置文件
    config_file = project_root / config_path
    if not config_file.exists():
        print(f"❌ 配置文件不存在: {config_path}")
        return False
    
    print(f"\n📋 读取配置文件: {config_path}")
    with open(config_file, 'r', encoding='utf-8') as f:
        config = yaml.safe_load(f)
    
    # 提取配置信息
    api_config = config.get('api_config', {})
    testnet = api_config.get('testnet', False)
    auth = api_config.get('auth', {})
    
    api_key_private_key = auth.get('api_key_private_key', '').strip()
    account_index = auth.get('account_index', 0)
    api_key_index = auth.get('api_key_index', 0)
    
    # 确定 BASE_URL
    if testnet:
        base_url = api_config.get('testnet_url', 'https://testnet.zklighter.elliot.ai')
    else:
        base_url = api_config.get('mainnet_url', 'https://mainnet.zklighter.elliot.ai')
    
    print(f"\n📝 配置信息:")
    print(f"   - 网络: {'测试网' if testnet else '主网'}")
    print(f"   - BASE_URL: {base_url}")
    print(f"   - Account Index: {account_index}")
    print(f"   - API Key Index: {api_key_index}")
    print(f"   - API Key Private Key: {api_key_private_key[:20]}...{api_key_private_key[-20:]}")
    
    # 验证 API Key
    if not api_key_private_key:
        print(f"\n❌ 错误: API Key Private Key 未配置")
        return False
    
    if not api_key_private_key.startswith('0x'):
        print(f"\n⚠️  警告: API Key Private Key 应该以 '0x' 开头，自动添加...")
        api_key_private_key = '0x' + api_key_private_key
    
    print(f"\n🔐 正在验证 API Key...")
    
    try:
        # 创建 SignerClient
        client = lighter.SignerClient(
            url=base_url,
            private_key=api_key_private_key,
            account_index=account_index,
            api_key_index=api_key_index,
        )
        
        # 检查客户端
        err = client.check_client()
        await client.close()
        
        if err is None:
            print(f"\n✅ API Key 验证成功！")
            print(f"\n配置信息正确，可以正常使用。")
            return True
        else:
            print(f"\n❌ API Key 验证失败")
            print(f"\n错误信息: {err}")
            print(f"\n可能的原因:")
            print(f"   1. API Key Private Key 不正确")
            print(f"   2. Account Index ({account_index}) 不正确")
            print(f"   3. API Key Index ({api_key_index}) 不正确")
            print(f"   4. 网络选择错误（当前: {'测试网' if testnet else '主网'}）")
            return False
            
    except Exception as e:
        print(f"\n❌ 验证过程中发生异常: {e}")
        import traceback
        traceback.print_exc()
        return False


if __name__ == "__main__":
    try:
        # 可以指定配置文件路径，默认使用 lighter_config.yaml
        config_path = sys.argv[1] if len(sys.argv) > 1 else "config/exchanges/lighter_config.yaml"
        success = asyncio.run(verify_api_key(config_path))
        sys.exit(0 if success else 1)
    except KeyboardInterrupt:
        print("\n\n已取消")
        sys.exit(1)
    except Exception as e:
        print(f"\n错误: {e}")
        import traceback
        traceback.print_exc()
        sys.exit(1)

