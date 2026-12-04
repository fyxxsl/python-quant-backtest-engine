import os
import time
from datetime import datetime
import pandas as pd
import logging
from typing import Tuple, Dict, Any, Optional

from db_core import get_db_connection, DB_PATH
from strategy import get_cached_calendar

from xtquant import xtdata

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(name)s - %(levelname)s - %(message)s')
logger = logging.getLogger("TechExecutionV2")

def calculate_etf_shares(target_amount: float, current_price: float) -> int:
    if current_price <= 0.001:
        return 0
    return (int(target_amount / current_price) // 100) * 100

def get_dynamic_anchor_high(df: pd.DataFrame) -> float:
    if df.empty or len(df) < 5:
        return df['close'].iloc[-1] if not df.empty else 0.0
        
    # 慢速轨
    df_history = df.iloc[:-3].copy()
    if len(df_history) < 7:
        base_anchor_high = df_history['close'].max()
    else:
        is_peak = df_history['close'] == df_history['close'].rolling(window=7, center=True, min_periods=1).max()
        peaks = df_history[is_peak]
        if not peaks.empty:
            base_anchor_high = peaks['close'].iloc[-1]
        else:
            base_anchor_high = df_history['close'].max()
            
    # ATR14 和探针
    df_probe = df.copy()
    df_probe['pct_change'] = df_probe['close'].pct_change()
    hl = df_probe['high'] - df_probe['low']
    hc = (df_probe['high'] - df_probe['close'].shift(1)).abs()
    lc = (df_probe['low'] - df_probe['close'].shift(1)).abs()
    tr = pd.concat([hl, hc, lc], axis=1).max(axis=1)
    atr14 = tr.rolling(window=14, min_periods=1).mean()
    ma5 = df_probe['close'].rolling(window=5, min_periods=1).mean()
    
    last_close = df_probe['close'].iloc[-1]
    last_ma5 = ma5.iloc[-1]
    last_atr14 = atr14.iloc[-1]
    drop_pct = df_probe['pct_change'].iloc[-1]
    
    # 连续阴跌探针：计算近3日累计跌幅
    if len(df_probe) >= 4:
        cumulative_drop_3d = (last_close / df_probe['close'].shift(3).iloc[-1]) - 1
    else:
        cumulative_drop_3d = 0.0
    
    if drop_pct < -0.04 or last_close < (last_ma5 - 1.5 * last_atr14) or cumulative_drop_3d < -0.08:
        # 探针被触发 (急跌或连续阴跌)，放宽至提取近 5 日的高点作为起跌点截取
        immediate_high = df_probe['close'].shift(1).rolling(window=5, min_periods=1).max().iloc[-1]
        if pd.isna(immediate_high):
            immediate_high = base_anchor_high
        return max(base_anchor_high, immediate_high)
        
    return base_anchor_high

class TechWaveExecutorV2:
    """
    A 股微观波段执行器 (V2 极值双轨机制)
    """
    def __init__(self, ticker: str = "159819.SZ"):
        self.ticker = ticker
        self.daily_lock = False
        # 配置参数
        self.x_drop_pct = 0.10      # 第一次建仓极值跌幅 X
        self.y_entry_amt = 100000.0  # 单次建仓金额 Y
        
        self._init_db()
        self._cross_day_position_heal()
        
    def _init_db(self):
        with get_db_connection() as conn:
            conn.execute('PRAGMA journal_mode=WAL;')
            # 主表精简结构
            conn.execute('''
                CREATE TABLE IF NOT EXISTS position_manager_v2 (
                    ticker TEXT PRIMARY KEY,
                    available_shares INTEGER DEFAULT 0,
                    locked_shares INTEGER DEFAULT 0,
                    tranche_count INTEGER DEFAULT 0,
                    avg_cost REAL DEFAULT 0.0,
                    last_update_time TEXT
                )
            ''')
            # 盈亏流水表
            conn.execute('''
                CREATE TABLE IF NOT EXISTS trade_history_v2 (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    ticker TEXT,
                    close_type TEXT,
                    sell_price REAL,
                    sell_shares INTEGER,
                    avg_cost_before_sell REAL,
                    pnl_amount REAL,
                    pnl_pct REAL,
                    trade_time TEXT
                )
            ''')

    def _cross_day_position_heal(self):
        current_date_str = datetime.now().strftime("%Y%m%d")
        try:
            with get_db_connection() as conn:
                cursor = conn.cursor()
                cursor.execute("SELECT locked_shares, last_update_time, available_shares FROM position_manager_v2 WHERE ticker = ?", (self.ticker,))
                row = cursor.fetchone()
                if row:
                    locked, last_update, available = row
                    # 简化逻辑：只要不是今天更新的，锁定的全部转可用
                    if locked > 0 and last_update and not last_update.startswith(datetime.now().strftime("%Y-%m-%d")):
                        logger.warning(f"[{self.ticker}] T+1 强制释放兜底 (数量: {locked})")
                        new_avail = available + locked
                        now_str = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
                        conn.execute('''
                            UPDATE position_manager_v2 
                            SET available_shares = ?, locked_shares = 0, last_update_time = ? 
                            WHERE ticker = ?
                        ''', (new_avail, now_str, self.ticker))
                        self.daily_lock = False
        except Exception as e:
            logger.error(f"[{self.ticker}] 跨日自愈失败: {e}")

    def _get_position_info(self) -> Dict[str, Any]:
        default_info = {
            "available_shares": 0, "locked_shares": 0,
            "tranche_count": 0, "avg_cost": 0.0,
            "last_update_time": None
        }
        try:
            with get_db_connection() as conn:
                cursor = conn.cursor()
                cursor.execute('''
                    SELECT available_shares, locked_shares, tranche_count, 
                           avg_cost, last_update_time 
                    FROM position_manager_v2 WHERE ticker = ?
                ''', (self.ticker,))
                res = cursor.fetchone()
                if res:
                    return {
                        "available_shares": res[0], "locked_shares": res[1],
                        "tranche_count": res[2], "avg_cost": res[3] or 0.0,
                        "last_update_time": res[4]
                    }
        except Exception as e:
            logger.error(f"无法读取仓位信息: {e}")
        return default_info

    def _update_buy_position(self, shares_added: int, date_str: str, cost_of_this_trade: float = 0.0):
        pos = self._get_position_info()
        old_total = pos["available_shares"] + pos["locked_shares"]
        
        new_locked = pos["locked_shares"] + shares_added
        new_tranche = pos["tranche_count"] + 1
        new_total = old_total + shares_added
        
        new_avg_cost = 0.0
        if new_total > 0:
            new_avg_cost = ((old_total * pos["avg_cost"]) + cost_of_this_trade) / new_total
            
        now_str = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

        with get_db_connection() as conn:
            conn.execute('''
                INSERT INTO position_manager_v2 
                (ticker, available_shares, locked_shares, tranche_count, avg_cost, last_update_time)
                VALUES (?, 0, ?, ?, ?, ?)
                ON CONFLICT(ticker) DO UPDATE SET
                    locked_shares = excluded.locked_shares,
                    tranche_count = excluded.tranche_count,
                    avg_cost = excluded.avg_cost,
                    last_update_time = excluded.last_update_time
            ''', (self.ticker, new_locked, new_tranche, new_avg_cost, now_str))

    def _clear_position(self, proceeds: float = 0.0):
        now_str = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        with get_db_connection() as conn:
            conn.execute('''
                UPDATE position_manager_v2
                SET available_shares = 0, locked_shares = 0, tranche_count = 0, last_update_time = ?
                WHERE ticker = ?
            ''', (now_str, self.ticker))

    def rollback_trade(self, action: str, shares: int, is_full_cancel: bool = True, cost: float = 0.0, proceeds: float = 0.0, lock_after_rollback: bool = False):
        pos = self._get_position_info()
        total_holdings = pos.get("available_shares", 0) + pos.get("locked_shares", 0)
        now_str = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        
        with get_db_connection() as conn:
            if action == "BUY":
                new_locked = max(0, pos.get("locked_shares", 0) - shares)
                new_tranche = pos.get("tranche_count", 0)
                if is_full_cancel:
                    new_tranche = max(0, new_tranche - 1)
                    
                new_total = pos.get("available_shares", 0) + new_locked
                new_avg = 0.0
                if new_total > 0:
                    new_avg = max(0.0, ((total_holdings * pos.get("avg_cost", 0.0)) - cost) / new_total)
                    
                conn.execute("""
                    UPDATE position_manager_v2
                    SET locked_shares = ?, tranche_count = ?, avg_cost = ?, last_update_time = ?
                    WHERE ticker = ?
                """, (new_locked, new_tranche, new_avg, now_str, self.ticker))
                
            elif "SELL" in action:
                new_avail = pos.get("available_shares", 0) + shares
                
                conn.execute("""
                    UPDATE position_manager_v2
                    SET available_shares = ?, last_update_time = ?
                    WHERE ticker = ?
                """, (new_avail, now_str, self.ticker))

        self.daily_lock = lock_after_rollback

    def adjust_fill(self, action: str, filled_shares: int, estimated_price: float, filled_price: float):
        if filled_shares <= 0 or abs(estimated_price - filled_price) < 0.0001:
            return
            
        pos = self._get_position_info()
        now_str = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        
        with get_db_connection() as conn:
            if action == "BUY":
                diff_cash = (estimated_price - filled_price) * filled_shares
                total_shares = pos.get("available_shares", 0) + pos.get("locked_shares", 0)
                new_avg_cost = pos.get("avg_cost", 0.0)
                if total_shares > 0:
                    total_cost = (pos.get("avg_cost", 0.0) * total_shares) - diff_cash
                    new_avg_cost = max(0.0, total_cost / total_shares)
                    
                conn.execute('''
                    UPDATE position_manager_v2
                    SET avg_cost = ?, last_update_time = ?
                    WHERE ticker = ?
                ''', (new_avg_cost, now_str, self.ticker))
                
            elif "SELL" in action:
                # 记录真实盈亏
                avg_cost = pos.get("avg_cost", 0.0)
                pnl_amount = (filled_price - avg_cost) * filled_shares if avg_cost > 0 else 0.0
                pnl_pct = (filled_price / avg_cost - 1) if avg_cost > 0 else 0.0
                close_type = "TAKE_PROFIT" if pnl_pct > 0 else "HARD_STOP"
                
                conn.execute('''
                    INSERT INTO trade_history_v2 
                    (ticker, close_type, sell_price, sell_shares, avg_cost_before_sell, pnl_amount, pnl_pct, trade_time)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                ''', (self.ticker, close_type, filled_price, filled_shares, avg_cost, pnl_amount, pnl_pct, now_str))
                
                conn.execute('''
                    UPDATE position_manager_v2
                    SET last_update_time = ?
                    WHERE ticker = ?
                ''', (now_str, self.ticker))

    def update(self, tick_time: str, current_price: float, current_bias: float = 0.0, yesterday_ma20: float = 0.0, is_risk_off: bool = False, current_vwap: float = 0.0, current_cash: float = 0.0, total_asset: float = 0.0, **kwargs) -> Dict[str, Any]:
        """
        V2 双轨执行核心流转
        """
        if self.daily_lock:
            return {"action": "HOLD", "reason": "Daily lock active"}

        # 宏观风控
        if is_risk_off:
            pos_info = self._get_position_info()
            avail = pos_info["available_shares"]
            if avail > 0:
                trade_val = avail * current_price
                proceeds = trade_val - max(trade_val * 0.5 / 10000, 5.0)
                self._clear_position(proceeds=proceeds)
                self.daily_lock = True
                return {"action": "SELL_ALL", "reason": "System RISK_OFF", "shares_sold": avail, "proceeds": proceeds, "is_win": current_price > pos_info["avg_cost"]}
            return {"action": "HOLD", "reason": "No position to sell during RISK_OFF"}

        pos = self._get_position_info()
        tranche = pos["tranche_count"]
        available_shares = pos["available_shares"]
        avg_cost = pos["avg_cost"]
        
        today_date_str = tick_time[:8]
        time_hm_str = tick_time[8:14] if len(tick_time) >= 14 else tick_time.replace(":", "")[-6:]
        
        # 获取极值及行情用于风控判断
        # 获取 120 天日线
        data_dict = xtdata.get_market_data_ex(["close", "high", "low"], [self.ticker], period="1d", count=120)
        df_daily = data_dict.get(self.ticker, pd.DataFrame())
        
        if df_daily.empty or len(df_daily) < 5:
            return {"action": "HOLD", "reason": "行情数据不足无法计算极值"}

        anchor_high = get_dynamic_anchor_high(df_daily)
        prev_close = df_daily['close'].iloc[-2]
        
        # ================================
        # 出场逻辑: 硬止损 & 周四止盈
        # ================================
        if available_shares > 0:
            # 硬性止损：两次建仓后，若仍浮亏 > 10% 则无条件清仓止损
            if tranche >= 2 and current_price <= avg_cost * 0.9:
                trade_val = available_shares * current_price
                proceeds = trade_val - max(trade_val * 0.5 / 10000, 5.0)
                self._clear_position(proceeds=proceeds)
                self.daily_lock = True
                return {
                    "action": "SELL_ALL", "ticker": self.ticker,
                    "reason": f"[硬止损] 两仓后浮亏触及 10% (成本:{avg_cost:.3f}, 现价:{current_price:.3f})",
                    "shares_sold": available_shares, "proceeds": proceeds, "is_win": False
                }
                
            # 周四止盈时间阀
            try:
                # 获取星期，0是周一，3是周四
                is_thursday = datetime.strptime(today_date_str, "%Y%m%d").weekday() == 3
            except Exception:
                is_thursday = False
                
            if is_thursday and current_price > avg_cost:
                daily_gain = (current_price / prev_close) - 1
                should_exit = False
                exit_reason = ""
                
                # 早盘冲高拦截
                if "093000" <= time_hm_str <= "100000" and daily_gain >= 0.01:
                    should_exit = True
                    exit_reason = "[周四止盈] 早盘冲高达标(>1%)"
                # 午后强制离场
                elif time_hm_str >= "140000":
                    should_exit = True
                    exit_reason = "[周四止盈] 午后强制离场(盈利态)"
                    
                if should_exit:
                    trade_val = available_shares * current_price
                    proceeds = trade_val - max(trade_val * 0.5 / 10000, 5.0)
                    self._clear_position(proceeds=proceeds)
                    self.daily_lock = True
                    return {
                        "action": "SELL_ALL", "ticker": self.ticker,
                        "reason": exit_reason,
                        "shares_sold": available_shares, "proceeds": proceeds, "is_win": True
                    }

        # ================================
        # 进场逻辑: 一建 & 二建
        # ================================
        if tranche == 0:
            # 一建
            if current_price <= anchor_high * (1 - self.x_drop_pct):
                shares = calculate_etf_shares(self.y_entry_amt, current_price)
                if shares > 0:
                    trade_val = shares * current_price
                    cost = trade_val + max(trade_val * 0.5 / 10000, 5.0)
                    self._update_buy_position(shares, today_date_str, cost)
                    self.daily_lock = True
                    return {
                        "action": "BUY", "ticker": self.ticker,
                        "shares": shares, "price": round(current_price * 1.01, 3),
                        "cost": cost, "reason": f"[一建] 极值锚点 {anchor_high:.3f} 跌幅触达"
                    }
        elif tranche == 1:
            # 二建: 较一建成本再跌 10%
            if current_price <= avg_cost * 0.9:
                shares = calculate_etf_shares(self.y_entry_amt, current_price)
                if shares > 0:
                    trade_val = shares * current_price
                    cost = trade_val + max(trade_val * 0.5 / 10000, 5.0)
                    self._update_buy_position(shares, today_date_str, cost)
                    self.daily_lock = True
                    return {
                        "action": "BUY", "ticker": self.ticker,
                        "shares": shares, "price": round(current_price * 1.01, 3),
                        "cost": cost, "reason": f"[二建] 较一建浮亏10% (基准:{avg_cost:.3f})"
                    }

        return {"action": "HOLD"}
        
    def on_day_end(self):
        self.daily_lock = False
        with get_db_connection() as conn:
            now_str = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
            conn.execute('''
                UPDATE position_manager_v2
                SET available_shares = available_shares + locked_shares,
                    locked_shares = 0, last_update_time = ?
                WHERE ticker = ?
            ''', (now_str, self.ticker))
            
            cursor = conn.cursor()
            cursor.execute('SELECT available_shares, locked_shares FROM position_manager_v2 WHERE ticker = ?', (self.ticker,))
            res = cursor.fetchone()
            if res and (res[0] + res[1] == 0):
                conn.execute('UPDATE position_manager_v2 SET tranche_count = 0, avg_cost = 0.0, last_update_time = ? WHERE ticker = ?', (now_str, self.ticker))
