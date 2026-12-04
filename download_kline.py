import datetime
import time
from xtquant import xtdata

def download_daily_kline(max_retries: int = 3) -> None:
    # 补全了宏观因子A所需的 000001.SH 和 399001.SZ
    target_pool: list[str] = [
        "159819.SZ", "159995.SZ", "159558.SZ", "515880.SH", "159531.SZ",  # Micro Engine
        "000998.SH", "000688.SH", "399006.SZ",  # Macro Engine (因子B)
        "000001.SH", "399001.SZ"                # Macro Engine (因子A：全市场成交额分母)
    ]
    
    start_date_str: str = (datetime.datetime.now() - datetime.timedelta(days=200)).strftime("%Y%m%d")
    
    for attempt in range(1, max_retries + 1):
        try:
            xtdata.download_history_data2(target_pool, period="1d", start_time=start_date_str)
            # 实盘引擎只需要 1d 数据算昨收，盘中靠实时 tick 驱动。
            # 如果后续您还要跑 backtest_weekly.py 回测，可以把下面这行 1m 数据的下载取消注释：
            # xtdata.download_history_data2(target_pool, period="1m", start_time=start_date_str)
            time.sleep(3)
            
            data_dict = xtdata.get_market_data_ex([], target_pool, period="1d", count=120)
            
            for tk in target_pool:
                if tk not in data_dict or data_dict[tk].empty:
                    raise ValueError(f"[{tk}] 缓存验证失败，盘前数据未实质落地")
                
            print("所有标的最新 K 线历史数据下载且校验完毕。")
            return

        except Exception as e:
            if attempt < max_retries:
                sleep_time = 2 ** attempt
                print(f"下载异常 [{e}]，{sleep_time} 秒后执行第 {attempt + 1} 次重试...")
                time.sleep(sleep_time)
            else:
                raise RuntimeError("连续重试彻底失败，阻断实盘引擎启动！")

if __name__ == "__main__":
    download_daily_kline()