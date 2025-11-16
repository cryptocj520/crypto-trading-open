#!/usr/bin/env python3
"""
查找正确的 API Key Index

尝试不同的 api_key_index 值，找到匹配的配置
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
    sys.exit(1)


async def test_api_key_index(base_url, api_key_private_key, account_index, api_key_index):
    """测试特定的 api_key_index"""
    try:
        client = lighter.SignerClient(
            url=base_url,
            private_key=api_key_private_key,
            account_index=account_index,
            api_key_index=api_key_index,
        )
        
        err = client.check_client()
        await client.close()
        
        return err is None
    except:
        return False


async def find_api_key_index(config_path="config/exchanges/lighter_config.yaml"):
    """查找正确的 API Key Index"""
    
    print("=" * 70)
    print("🔍 查找正确的 API Key Index")
    print("=" * 70)
    
    # 读取配置文件
    config_file = project_root / config_path
    if not config_file.exists():
        print(f"❌ 配置文件不存在: {config_path}")
        return
    
    with open(config_file, 'r', encoding='utf-8') as f:
        config = yaml.safe_load(f)
    
    # 提取配置信息
    api_config = config.get('api_config', {})
    testnet = api_config.get('testnet', False)
    auth = api_config.get('auth', {})
    
    api_key_private_key = auth.get('api_key_private_key', '').strip()
    account_index = auth.get('account_index', 0)
    
    # 确定 BASE_URL
    if testnet:
        base_url = api_config.get('testnet_url', 'https://testnet.zklighter.elliot.ai')
    else:
        base_url = api_config.get('mainnet_url', 'https://mainnet.zklighter.elliot.ai')
    
    if not api_key_private_key:
        print(f"\n❌ 错误: API Key Private Key 未配置")
        return
    
    if not api_key_private_key.startswith('0x'):
        api_key_private_key = '0x' + api_key_private_key
    
    print(f"\n📝 配置信息:")
    print(f"   - 网络: {'测试网' if testnet else '主网'}")
    print(f"   - BASE_URL: {base_url}")
    print(f"   - Account Index: {account_index}")
    print(f"   - API Key Private Key: {api_key_private_key[:20]}...{api_key_private_key[-20:]}")
    
    print(f"\n🔍 正在尝试不同的 API Key Index (0-10)...")
    print(f"   这可能需要一些时间...\n")
    
    # 尝试不同的 api_key_index
    found = False
    for api_key_index in range(0, 11):  # 尝试 0-10
        print(f"   尝试 API Key Index {api_key_index}...", end='\r')
        
        success = await test_api_key_index(
            base_url, 
            api_key_private_key, 
            account_index, 
            api_key_index
        )
        
        if success:
            print(f"\n\n✅ 找到了！")
            print(f"\n正确的配置:")
            print(f"   - Account Index: {account_index}")
            print(f"   - API Key Index: {api_key_index}")
            print(f"   - API Key Private Key: {api_key_private_key}")
            print(f"   - 网络: {'测试网' if testnet else '主网'}")
            
            print(f"\n请更新 config/exchanges/lighter_config.yaml:")
            print(f"\n  auth:")
            print(f"    api_key_private_key: \"{api_key_private_key}\"")
            print(f"    account_index: {account_index}")
            print(f"    api_key_index: {api_key_index}")
            
            found = True
            break
    
    if not found:
        print(f"\n\n❌ 在 API Key Index 0-10 范围内未找到匹配的配置")
        print(f"\n可能的原因:")
        print(f"   1. API Key Private Key 不正确")
        print(f"   2. Account Index ({account_index}) 不正确")
        print(f"   3. 网络选择错误（当前: {'测试网' if testnet else '主网'}）")
        print(f"   4. API Key Index 超出范围（> 10）")


if __name__ == "__main__":
    try:
        config_path = sys.argv[1] if len(sys.argv) > 1 else "config/exchanges/lighter_config.yaml"
        asyncio.run(find_api_key_index(config_path))
    except KeyboardInterrupt:
        print("\n\n已取消")
    except Exception as e:
        print(f"\n错误: {e}")
        import traceback
        traceback.print_exc()

