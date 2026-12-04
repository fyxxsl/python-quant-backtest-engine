import pandas as pd
from xtquant import xtdata
import time
from tech_execution import calculate_volatility_scalar, Tranche

def test_targets():
    target_pool = ["159995.SZ", "159558.SZ", "515880.SH"]
    
    # 确保有最近的数据用于计算 MA20
    data_dict = xtdata.get_market_data_ex(["close"], target_pool, period="1d", count=20, dividend_type='front')
    
    # 获取最新的实时 tick 价格
    tick_dict = xtdata.get_full_tick(target_pool)
    
    tranche_config = Tranche()
    
    print("="*40)
    print("=== 自适应波动率网格状态检查 ===")
    print("="*40)
    
    for tk in target_pool:
        vol_scalar = calculate_volatility_scalar(tk)
        dynamic_thresholds = tranche_config.get_dynamic_thresholds(vol_scalar)
        cooldown_days = max(3, min(7, int(3 * vol_scalar)))
        
        # 计算 MA20 和 Bias
        if tk in data_dict and not data_dict[tk].empty:
            df = data_dict[tk]
            ma20 = df['close'].mean()
            
            current_price = df['close'].iloc[-1]
            if tk in tick_dict and 'lastPrice' in tick_dict[tk]:
                current_price = tick_dict[tk]['lastPrice']
                
            bias = (current_price - ma20) / ma20 if ma20 > 0 else 0
            
            print(f"\n[Target]: {tk}")
            print(f"当前价格: {current_price:.3f}, MA20: {ma20:.3f}, 当前 BIAS: {bias*100:.2f}%")
            print(f"ATR 波动率缩放 (vol_scalar): {vol_scalar:.3f}")
            print(f"动态冷却期: {cooldown_days} 天")
            
            t0_threshold = dynamic_thresholds[0]
            t1_threshold = dynamic_thresholds[1]
            t2_threshold = dynamic_thresholds[2]
            
            print(f"T0 建仓阈值: {t0_threshold*100:.2f}% (静态基准: -2.00%)")
            print(f"T1 建仓阈值: {t1_threshold*100:.2f}% (静态基准: -4.50%)")
            print(f"T2 建仓阈值: {t2_threshold*100:.2f}% (静态基准: -7.00%)")
            
            if bias <= t0_threshold:
                if bias <= t2_threshold:
                    print(f"[命中 T2] 当前 BIAS 已穿透 T2 极值防线!")
                elif bias <= t1_threshold:
                    print(f"[命中 T1] 当前 BIAS 已穿透 T1 防线!")
                else:
                    print(f"[命中 T0] 当前 BIAS {bias*100:.2f}% 满足 T0 建仓阈值!")
            else:
                print(f"[未命中] 距离 T0 建仓还需下跌约 {(bias - t0_threshold)*100:.2f}%")
        else:
            print(f"\n[错误] 无法获取标的 {tk} 的 K线数据。")

if __name__ == "__main__":
    test_targets()
