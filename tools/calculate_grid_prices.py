#!/usr/bin/env python3
"""
计算网格价格工具

根据配置文件计算并列出所有网格价格
"""

import sys
import yaml
from pathlib import Path
from decimal import Decimal
from typing import Dict, Any, List

# 添加项目根目录到路径
project_root = Path(__file__).parent.parent
sys.path.insert(0, str(project_root))


def load_grid_config(config_path: str) -> Dict[str, Any]:
    """加载网格配置文件"""
    with open(config_path, 'r', encoding='utf-8') as f:
        config = yaml.safe_load(f)
    return config.get('grid_system', {})


def calculate_grid_prices(config: Dict[str, Any], current_price: Decimal) -> List[Decimal]:
    """
    计算所有网格价格
    
    Args:
        config: 网格配置
        current_price: 当前价格
        
    Returns:
        网格价格列表（从低到高）
    """
    grid_type = config.get('grid_type', '')
    grid_interval = Decimal(str(config.get('grid_interval', 1)))
    
    if 'follow' in grid_type:
        # 价格移动网格
        follow_grid_count = config.get('follow_grid_count', 200)
        price_offset_grids = config.get('price_offset_grids', 0)
        
        # 计算上边界（当前价格 + 偏移格数）
        upper_boundary = current_price + Decimal(str(price_offset_grids)) * grid_interval
        
        # 计算下边界（上边界 - 网格数量 * 间隔）
        lower_boundary = upper_boundary - Decimal(str(follow_grid_count)) * grid_interval
        
        # 生成所有网格价格
        grid_prices = []
        for i in range(follow_grid_count + 1):
            price = lower_boundary + Decimal(str(i)) * grid_interval
            grid_prices.append(price)
        
        return grid_prices, lower_boundary, upper_boundary
    
    elif 'martingale' in grid_type or grid_type == 'long' or grid_type == 'short':
        # 固定范围网格或马丁网格
        price_range = config.get('price_range')
        if price_range and isinstance(price_range, dict):
            lower_price = Decimal(str(price_range.get('lower_price', 0)))
            upper_price = Decimal(str(price_range.get('upper_price', 0)))
        else:
            # 如果没有 price_range，使用 follow_grid_count 计算
            follow_grid_count = config.get('follow_grid_count', 200)
            price_offset_grids = config.get('price_offset_grids', 0)
            upper_boundary = current_price + Decimal(str(price_offset_grids)) * grid_interval
            lower_price = upper_boundary - Decimal(str(follow_grid_count)) * grid_interval
            upper_price = upper_boundary
        
        # 生成所有网格价格
        grid_prices = []
        price = lower_price
        while price <= upper_price:
            grid_prices.append(price)
            price += grid_interval
        
        return grid_prices, lower_price, upper_price
    
    else:
        # 默认：使用固定范围
        grid_count = 200
        lower_price = current_price * Decimal('0.95')
        upper_price = current_price * Decimal('1.05')
        
        grid_prices = []
        price = lower_price
        while price <= upper_price:
            grid_prices.append(price)
            price += grid_interval
        
        return grid_prices, lower_price, upper_price


def format_price(price: Decimal, decimals: int = 2) -> str:
    """格式化价格"""
    return f"{price:.{decimals}f}"


def main():
    """主函数"""
    import argparse
    
    parser = argparse.ArgumentParser(
        description='计算网格价格',
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
示例:
  # 使用配置文件中的默认价格
  python3 tools/calculate_grid_prices.py config/grid/lighter-long-perp-eth.yaml
  
  # 指定价格
  python3 tools/calculate_grid_prices.py config/grid/lighter-long-perp-eth.yaml --price 3000
  
  # 只显示前20个和后20个网格
  python3 tools/calculate_grid_prices.py config/grid/lighter-long-perp-eth.yaml --price 3000 --limit 20
        """
    )
    
    parser.add_argument(
        'config',
        type=str,
        help='网格配置文件路径'
    )
    
    parser.add_argument(
        '--price',
        type=float,
        default=None,
        help='当前价格（如果不提供，将使用默认值）'
    )
    
    parser.add_argument(
        '--limit',
        type=int,
        default=None,
        help='限制显示的网格数量（显示前N个和后N个，中间用...省略）'
    )
    
    args = parser.parse_args()
    
    # 加载配置
    config_path = Path(args.config)
    if not config_path.exists():
        print(f"❌ 配置文件不存在: {args.config}")
        sys.exit(1)
    
    print(f"📋 加载配置文件: {args.config}")
    config = load_grid_config(str(config_path))
    
    # 获取当前价格
    if args.price:
        current_price = Decimal(str(args.price))
    else:
        # 默认价格
        symbol = config.get('symbol', 'ETH').upper()
        default_prices = {
            'BTC': Decimal('100000'),
            'ETH': Decimal('3000'),
            'SOL': Decimal('200'),
        }
        current_price = default_prices.get(symbol, Decimal('1000'))
        print(f"💡 使用默认价格: ${current_price:,.2f} (可通过 --price 参数指定)")
    
    # 计算网格价格
    grid_prices, lower_boundary, upper_boundary = calculate_grid_prices(config, current_price)
    
    # 显示配置信息
    grid_type = config.get('grid_type', 'N/A')
    grid_interval = Decimal(str(config.get('grid_interval', 1)))
    price_decimals = config.get('price_decimals', 2)
    
    print("\n" + "=" * 80)
    print("📊 网格价格计算")
    print("=" * 80)
    print(f"\n📋 配置信息:")
    print(f"   - 交易对: {config.get('symbol', 'N/A')}")
    print(f"   - 网格类型: {grid_type}")
    print(f"   - 当前价格: ${current_price:,.2f}")
    print(f"   - 网格间隔: ${grid_interval:,.2f}")
    print(f"   - 网格数量: {len(grid_prices) - 1} 格")
    print(f"   - 价格范围: ${lower_boundary:,.2f} - ${upper_boundary:,.2f}")
    print(f"   - 总宽度: ${upper_boundary - lower_boundary:,.2f} ({(upper_boundary - lower_boundary) / current_price * 100:.2f}%)")
    
    # 找到当前价格所在的网格位置
    current_grid_index = None
    for i, price in enumerate(grid_prices):
        if price <= current_price < price + grid_interval:
            current_grid_index = i
            break
    
    if current_grid_index is None:
        # 如果当前价格在网格范围外
        if current_price < grid_prices[0]:
            current_grid_index = 0
        else:
            current_grid_index = len(grid_prices) - 1
    
    print(f"   - 当前价格所在网格: 第 {current_grid_index + 1} 格 (价格: ${grid_prices[current_grid_index]:,.2f})")
    
    # 显示网格价格
    print(f"\n📋 所有网格价格 ({len(grid_prices)} 个网格线):")
    print("=" * 80)
    
    if args.limit and len(grid_prices) > args.limit * 2:
        # 只显示前N个和后N个
        print(f"   (显示前 {args.limit} 个和后 {args.limit} 个，中间省略 {len(grid_prices) - args.limit * 2} 个)")
        print()
        
        # 前N个
        for i in range(args.limit):
            marker = " ← 当前价格" if i == current_grid_index else ""
            print(f"   网格 {i+1:4d}: ${format_price(grid_prices[i], price_decimals):>12} {marker}")
        
        print(f"   ... (省略 {len(grid_prices) - args.limit * 2} 个网格) ...")
        
        # 后N个
        start_idx = len(grid_prices) - args.limit
        for i in range(start_idx, len(grid_prices)):
            marker = " ← 当前价格" if i == current_grid_index else ""
            print(f"   网格 {i+1:4d}: ${format_price(grid_prices[i], price_decimals):>12} {marker}")
    else:
        # 显示所有网格
        for i, price in enumerate(grid_prices):
            marker = " ← 当前价格" if i == current_grid_index else ""
            print(f"   网格 {i+1:4d}: ${format_price(price, price_decimals):>12} {marker}")
    
    print("=" * 80)
    
    # 显示关键网格
    print(f"\n🎯 关键网格:")
    print(f"   - 最低网格: 网格 1 = ${format_price(grid_prices[0], price_decimals)}")
    print(f"   - 当前网格: 网格 {current_grid_index + 1} = ${format_price(grid_prices[current_grid_index], price_decimals)}")
    print(f"   - 最高网格: 网格 {len(grid_prices)} = ${format_price(grid_prices[-1], price_decimals)}")
    
    # 计算订单信息
    order_amount = Decimal(str(config.get('order_amount', 0.005)))
    print(f"\n💰 订单信息:")
    print(f"   - 每格订单数量: {order_amount} {config.get('symbol', 'ETH')}")
    print(f"   - 每格订单价值: ${order_amount * current_price:,.2f} (按当前价格计算)")
    
    # 计算总资金需求
    total_grids = len(grid_prices) - 1
    total_capital = order_amount * current_price * Decimal(str(total_grids))
    print(f"   - 总网格数: {total_grids} 格")
    print(f"   - 预估总资金需求: ${total_capital:,.2f} (按当前价格计算)")
    
    print("\n" + "=" * 80)
    print("✅ 计算完成")
    print("=" * 80)


if __name__ == "__main__":
    main()

