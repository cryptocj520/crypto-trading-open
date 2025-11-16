#!/usr/bin/env python3
"""
修复 Lighter API SSL 证书验证问题

诊断和修复 SSL 证书验证失败的问题
"""

import sys
import ssl
import subprocess
from pathlib import Path

def check_ssl_certificates():
    """检查 SSL 证书配置"""
    print("=" * 70)
    print("🔍 SSL 证书诊断")
    print("=" * 70)
    print()
    
    # 检查 Python 证书路径
    print("1. Python SSL 证书路径:")
    try:
        import ssl
        paths = ssl.get_default_verify_paths()
        print(f"   CA 文件: {paths.cafile}")
        print(f"   CA 路径: {paths.capath}")
        
        # 检查文件是否存在
        if paths.cafile and Path(paths.cafile).exists():
            size = Path(paths.cafile).stat().st_size
            print(f"   ✅ 证书文件存在 ({size} 字节)")
        else:
            print(f"   ❌ 证书文件不存在")
    except Exception as e:
        print(f"   ❌ 检查失败: {e}")
    
    print()
    print("2. 系统证书文件:")
    system_certs = [
        "/etc/ssl/cert.pem",
        "/usr/local/etc/openssl/cert.pem",
        "/opt/homebrew/etc/openssl/cert.pem"
    ]
    for cert_path in system_certs:
        if Path(cert_path).exists():
            size = Path(cert_path).stat().st_size
            print(f"   ✅ {cert_path} ({size} 字节)")
        else:
            print(f"   ❌ {cert_path} (不存在)")
    
    print()
    print("3. 测试 SSL 连接:")
    try:
        import socket
        import ssl
        
        context = ssl.create_default_context()
        with socket.create_connection(("mainnet.zklighter.elliot.ai", 443), timeout=5) as sock:
            with context.wrap_socket(sock, server_hostname="mainnet.zklighter.elliot.ai") as ssock:
                cert = ssock.getpeercert()
                print(f"   ✅ SSL 连接成功")
                print(f"   证书主题: {cert.get('subject', 'N/A')}")
                print(f"   证书颁发者: {cert.get('issuer', 'N/A')}")
    except ssl.SSLCertVerificationError as e:
        print(f"   ❌ SSL 证书验证失败: {e}")
        return False
    except Exception as e:
        print(f"   ❌ 连接失败: {e}")
        return False
    
    return True

def suggest_fixes():
    """建议修复方案"""
    print()
    print("=" * 70)
    print("💡 修复建议")
    print("=" * 70)
    print()
    
    print("方案 1: 更新 conda 环境的证书")
    print("   运行以下命令:")
    print("   conda activate crypto311")
    print("   conda install -c conda-forge certifi")
    print()
    
    print("方案 2: 手动更新证书（macOS）")
    print("   如果使用系统 Python:")
    print("   /Applications/Python\\ 3.11/Install\\ Certificates.command")
    print()
    
    print("方案 3: 设置环境变量（临时方案，不推荐）")
    print("   export SSL_CERT_FILE=/etc/ssl/cert.pem")
    print("   或")
    print("   export REQUESTS_CA_BUNDLE=/etc/ssl/cert.pem")
    print()
    
    print("方案 4: 联系 Lighter 支持")
    print("   报告 SSL 证书主机名不匹配的问题")
    print("   这可能是服务器端的证书配置问题")

def main():
    """主函数"""
    success = check_ssl_certificates()
    
    if not success:
        suggest_fixes()
        print()
        print("=" * 70)
        print("⚠️  检测到 SSL 证书问题")
        print("=" * 70)
        print()
        print("当前问题: SSL 证书验证失败")
        print("可能原因:")
        print("   1. conda 环境的证书过期或缺失")
        print("   2. 服务器端证书配置问题")
        print("   3. DNS 解析问题")
        print()
        print("建议先尝试方案 1 更新证书")
        return 1
    else:
        print()
        print("=" * 70)
        print("✅ SSL 证书配置正常")
        print("=" * 70)
        return 0

if __name__ == "__main__":
    sys.exit(main())

