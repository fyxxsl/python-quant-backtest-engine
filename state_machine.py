import time
import logging
from datetime import datetime
# 直接从 strategy 导入依赖的因子和日历缓存钩子
from strategy import (
    evaluate_factor_a, 
    evaluate_factor_b, 
    evaluate_factor_c, 
    get_cached_calendar
)
from db_core import get_db_connection

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(name)s - %(levelname)s - %(message)s')
logger = logging.getLogger("StateEvaluator")

def check_rebound_override(target_date: str) -> tuple[bool, str]:
    from xtquant import xtdata
    import pandas as pd
    
    ticker = "159531.SZ"
    data_dict = xtdata.get_market_data_ex(
        field_list=["close", "amount", "volume"],
        stock_list=[ticker],
        period="1d",
        count=20,
        end_time=target_date,
        dividend_type='back'
    )
    if ticker not in data_dict or data_dict[ticker].empty:
        return False, "微盘 ETF 159531.SZ 数据缺失"
        
    df = data_dict[ticker]
    if len(df) < 5:
        return False, "微盘 ETF 数据不足5日，无法计算 MA5"
        
    vol = df["volume"]
    ma5_vol = vol.rolling(window=5).mean()
    
    last_vol = vol.iloc[-1]
    last_ma5 = ma5_vol.iloc[-1]
    
    last_close = df["close"].iloc[-1]
    last_amount = df["amount"].iloc[-1]
    date = df.index[-1]
    
    if last_vol == 0:
        vwap = last_close
    else:
        raw_vwap = last_amount / last_vol
        if raw_vwap > last_close * 10:
            vwap = raw_vwap / 100
        else:
            vwap = raw_vwap
            
    is_triggered = bool((last_close > vwap) and (last_vol > last_ma5 * 1.2))
    
    msg = f"[{date}] {ticker} (Close:{last_close:.3f}, VWAP:{vwap:.3f}, Vol:{last_vol}, MA5_Vol:{last_ma5:.1f})"
    
    return is_triggered, msg

class StateEvaluator:
    def __init__(self):
        self._init_db()
        
    def _init_db(self):
        """确保 system_state 表存在，依靠外层 Context Manager 自动 commit"""
        with get_db_connection() as conn:
            conn.execute('''
                CREATE TABLE IF NOT EXISTS system_state (
                    trade_date TEXT PRIMARY KEY,
                    is_risk_off INTEGER,
                    trigger_reasons TEXT
                )
            ''')
            
    def evaluate(self, target_date: str) -> tuple[bool, str]:
        """
        评估 A、B、C 因子，执行 3 选 2 逻辑并落盘。
        """
        logger.info(f"[{target_date}] 启动宏观状态评估...")
        
        # 纯逻辑层调用 (无状态)
        res_a, reason_a = evaluate_factor_a(target_date)
        res_b, reason_b = evaluate_factor_b(target_date)
        res_c, reason_c = evaluate_factor_c(target_date)
        
        # 收集触发的因子
        triggers = []
        if res_a: triggers.append("A")
        if res_b: triggers.append("B")
        if res_c:
            if "多杀多踩踏" in reason_c:
                logger.info(f"[{target_date}] 因子C触发多杀多踩踏(恐慌冰点)，放行抄底，不计入 RISK_OFF 投票。")
            else:
                triggers.append("C")
            
        # 3选2 状态路由
        is_risk_off = 1 if len(triggers) >= 2 else 0
        trigger_reasons = ",".join(triggers) if triggers else "None"
        
        # 反弹劫持豁免机制 (要求不论是否触发都需要展示，故无条件计算)
        override_res, override_reason = check_rebound_override(target_date)
        if override_res:
            rebound_msg = f"[已触发] {override_reason}"
            if is_risk_off == 1:
                logger.warning(f"[{target_date}] 触发 Rebound Override 豁免机制！强行纠正状态为 RISK_ON。详: {override_reason}")
                is_risk_off = 0
                trigger_reasons += " [Override]"
        else:
            rebound_msg = f"[未触发] {override_reason}"
        
        detail_msg = (f"A:[{res_a}]{reason_a} | B:[{res_b}]{reason_b} | C:[{res_c}]{reason_c} | 豁免探针:{rebound_msg}")
        
        # 原子的 UPSERT 写入
        # 严格遵守 db_core 规范：不写 conn.commit()，退出 with 块时自动提交
        with get_db_connection() as conn:
            conn.execute('''
                INSERT INTO system_state (trade_date, is_risk_off, trigger_reasons)
                VALUES (?, ?, ?)
                ON CONFLICT(trade_date) DO UPDATE SET
                    is_risk_off = excluded.is_risk_off,
                    trigger_reasons = excluded.trigger_reasons
            ''', (target_date, is_risk_off, trigger_reasons))
            
        logger.info(f"[{target_date}] 持久化状态: {'RISK_OFF' if is_risk_off else 'RISK_ON'} | {trigger_reasons}")
        return bool(is_risk_off), detail_msg

def get_t_minus_1_date() -> str:
    """强制使用 akshare 全局缓存日历获取绝对 T-1"""
    try:
        cal_df = get_cached_calendar()
        today = datetime.now().strftime("%Y%m%d")
        
        # Pandas 向量化过滤，提取所有早于今天的日期
        past_dates = cal_df[cal_df['trade_date'] < today]['trade_date'].tolist()
        
        if not past_dates:
            raise ValueError("日历数据异常：无法获取历史交易日")
            
        return past_dates[-1]
    except Exception as e:
        logger.error(f"日历计算异常: {e}")
        raise

if __name__ == "__main__":
    start_time = time.time()
    
    # 1. 强制获取日历 T-1 (穿透长假/周末断层)
    t_minus_1_date = get_t_minus_1_date()
    
    # 2. 执行独立求值与持久化
    evaluator = StateEvaluator()
    is_risk_off, detail_msg = evaluator.evaluate(t_minus_1_date)
    
    # 3. 输出汇总
    elapsed = time.time() - start_time
    state_str = "RISK_OFF (空仓避险)" if is_risk_off else "RISK_ON (可以持仓)"
    
    print("\n" + "=" * 50)
    print(f"评估基准日: {t_minus_1_date}")
    print(f"最终判定状态: {state_str}")
    print(f"因子判定明细: {detail_msg}")
    print(f"引擎执行耗时: {elapsed:.3f} 秒")
    print("=" * 50)