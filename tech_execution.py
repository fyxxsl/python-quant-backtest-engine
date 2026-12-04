import os
import time
from datetime import datetime
import pandas as pd
import logging
from typing import Tuple, Dict, Any, Optional
from dataclasses import dataclass, field

# 假定从你的上下文依赖中导入
from db_core import get_db_connection, DB_PATH
from strategy import get_cached_calendar  # 强制使用全局缓存的日历，禁止在热路径发起 HTTP 请求

from xtquant import xtdata

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(name)s - %(levelname)s - %(message)s')
logger = logging.getLogger("TechExecution")

def calculate_etf_shares(target_amount: float, current_price: float) -> int:
    if current_price <= 0.001:
        return 0
    return (int(target_amount / current_price) // 100) * 100

@dataclass
class Tranche:
    base_thresholds: list[float] = field(default_factory=lambda: [-0.02, -0.045, -0.07])

    def get_dynamic_thresholds(self, vol_scalar: float) -> list[float]:
        return [base * vol_scalar for base in self.base_thresholds]

def calculate_volatility_scalar(ticker: str) -> float:
    try:
        data_dict = xtdata.get_market_data_ex(["high", "low", "close"], [ticker], period="1d", count=120, dividend_type='front')
        if ticker not in data_dict or data_dict[ticker].empty:
            return 1.0
        
        df = data_dict[ticker].copy()
        if len(df) < 15:
            return 1.0
            
        df['pct_change'] = (df['close'] - df['close'].shift(1)) / df['close'].shift(1)
        
        hl = df['high'] - df['low']
        hc = (df['high'] - df['close'].shift(1)).abs()
        lc = (df['low'] - df['close'].shift(1)).abs()
        
        tr = pd.concat([hl, hc, lc], axis=1).max(axis=1)
        
        is_ex_div = df['pct_change'] <= -0.21
        tr = tr.mask(is_ex_div, hl)
        
        df['atr14'] = tr.rolling(window=14).mean()
        df['atr90_mean'] = df['atr14'].rolling(window=90).mean()
        
        latest_atr14 = df['atr14'].iloc[-1]
        latest_atr90 = df['atr90_mean'].iloc[-1]
        
        if pd.isna(latest_atr14) or pd.isna(latest_atr90) or latest_atr90 <= 0:
            return 1.0
            
        vol_scalar = latest_atr14 / latest_atr90
        return max(1.0, float(vol_scalar))
    except Exception as e:
        logger.error(f"[{ticker}] ATR calc failed: {e}")
        return 1.0

class TechWaveExecutor:
    """
    A 股科技标的微观波段执行器（低频极值策略）
    基于宏观系统状态以及 MA20 乖离率 (BIAS) 进行信号判定与仓位控制。
    """
    def __init__(self, ticker: str = "159995.SZ", sell_threshold: float = 0.20, roi_take_profit: float = 0.15):
        self.ticker = ticker
        self.sell_threshold = sell_threshold
        self.roi_take_profit = roi_take_profit
        self.daily_lock = False
        self.has_liquidated_after_hours = False
        self.tranche_armed: dict[int, bool] = {0: False, 1: False, 2: False}
        
        self.tranche_config = Tranche()
        self.vol_scalar = calculate_volatility_scalar(self.ticker)
        self.dynamic_cooldown_days = max(3, min(7, int(3 * self.vol_scalar)))
        logger.info(f"[{self.ticker}] Init with vol_scalar={self.vol_scalar:.2f}, cooldown={self.dynamic_cooldown_days}")
        
        self._init_db()
        self._cross_day_position_heal()
        
    def _init_db(self):
        """安全且幂等的 Schema 演进，抛弃 try-except 暴力探测"""
        with get_db_connection() as conn:
            conn.execute('PRAGMA journal_mode=WAL;')
            
            # 创建主表 (如果不存在)
            conn.execute('''
                CREATE TABLE IF NOT EXISTS position_manager (
                    ticker TEXT PRIMARY KEY,
                    available_shares INTEGER DEFAULT 0,
                    locked_shares INTEGER DEFAULT 0,
                    last_buy_date TEXT,
                    tranche_count INTEGER DEFAULT 0,
                    avg_cost REAL DEFAULT 0.0,
                    max_roi REAL DEFAULT 0.0,
                    allocated_cash REAL DEFAULT 100000.0,
                    last_update_time TEXT
                )
            ''')
            
            # 安全检查并补全列 (兼容旧版 sqlite 升级)
            cursor = conn.cursor()
            cursor.execute("PRAGMA table_info(position_manager)")
            existing_columns = [row[1] for row in cursor.fetchall()]
            
            # 定义需保障的列及其默认定义
            required_columns = {
                "available_shares": "INTEGER DEFAULT 0",
                "locked_shares": "INTEGER DEFAULT 0",
                "avg_cost": "REAL DEFAULT 0.0",
                "max_roi": "REAL DEFAULT 0.0",
                "allocated_cash": "REAL DEFAULT 100000.0",
                "last_update_time": "TEXT"
            }
            
            for col, col_def in required_columns.items():
                if col not in existing_columns:
                    conn.execute(f"ALTER TABLE position_manager ADD COLUMN {col} {col_def}")
            # 退出 with 块，外层自动 commit

    def _cross_day_position_heal(self):
        current_date_str = datetime.now().strftime("%Y%m%d")
        try:
            with get_db_connection() as conn:
                cursor = conn.cursor()
                cursor.execute("SELECT locked_shares, last_buy_date, available_shares FROM position_manager WHERE ticker = ?", (self.ticker,))
                row = cursor.fetchone()
                if row:
                    locked, last_buy, available = row
                    if locked > 0 and last_buy and last_buy < current_date_str:
                        logger.warning(f"[{self.ticker}] 检测到跨日残留锁定仓位，执行 T+1 强制释放兜底 (数量: {locked})")
                        new_avail = available + locked
                        now_str = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
                        conn.execute('''
                            UPDATE position_manager 
                            SET available_shares = ?, locked_shares = 0, last_update_time = ? 
                            WHERE ticker = ?
                        ''', (new_avail, now_str, self.ticker))
                        self.daily_lock = False
        except Exception as e:
            logger.error(f"[{self.ticker}] 跨日状态自愈失败: {e}")


    def _get_position_info(self) -> Dict[str, Any]:
        default_info = {
            "available_shares": 0, "locked_shares": 0, "last_buy_date": None,
            "tranche_count": 0, "avg_cost": 0.0, "max_roi": 0.0,
            "allocated_cash": 100000.0, "last_update_time": None
        }
        try:
            with get_db_connection() as conn:
                cursor = conn.cursor()
                cursor.execute('''
                    SELECT available_shares, locked_shares, last_buy_date, tranche_count, 
                           avg_cost, max_roi, allocated_cash, last_update_time 
                    FROM position_manager WHERE ticker = ?
                ''', (self.ticker,))
                res = cursor.fetchone()
                if res:
                    return {
                        "available_shares": res[0], "locked_shares": res[1],
                        "last_buy_date": res[2], "tranche_count": res[3],
                        "avg_cost": res[4] or 0.0, "max_roi": res[5] or 0.0,
                        "allocated_cash": res[6] or 100000.0, "last_update_time": res[7]
                    }
        except Exception as e:
            logger.error(f"无法读取仓位信息: {e}")
        return default_info

    def _update_buy_position(self, shares_added: int, date_str: str, cost_of_this_trade: float = 0.0):
        pos = self._get_position_info()
        old_total_shares = pos["available_shares"] + pos["locked_shares"]
        
        new_locked = pos["locked_shares"] + shares_added
        new_tranche = pos["tranche_count"] + 1
        new_total_shares = old_total_shares + shares_added
        
        new_avg_cost = 0.0
        if new_total_shares > 0:
            new_avg_cost = ((old_total_shares * pos["avg_cost"]) + cost_of_this_trade) / new_total_shares
            
        new_allocated_cash = pos.get("allocated_cash", 100000.0) - cost_of_this_trade
        now_str = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

        # 强制使用原子级 UPSERT 替代 INSERT + UPDATE，消除锁窗期
        with get_db_connection() as conn:
            conn.execute('''
                INSERT INTO position_manager 
                (ticker, available_shares, locked_shares, last_buy_date, tranche_count, avg_cost, max_roi, allocated_cash, last_update_time)
                VALUES (?, 0, ?, ?, ?, ?, 0.0, ?, ?)
                ON CONFLICT(ticker) DO UPDATE SET
                    locked_shares = excluded.locked_shares,
                    last_buy_date = excluded.last_buy_date,
                    tranche_count = excluded.tranche_count,
                    avg_cost = excluded.avg_cost,
                    max_roi = 0.0,
                    allocated_cash = excluded.allocated_cash,
                    last_update_time = excluded.last_update_time
            ''', (self.ticker, new_locked, date_str, new_tranche, new_avg_cost, new_allocated_cash, now_str))
        logger.info(f"[{self.ticker}] 仓位/成本已更新，max_roi 被重置")
            
    def rollback_trade(self, action: str, shares: int, is_full_cancel: bool = True, cost: float = 0.0, proceeds: float = 0.0, lock_after_rollback: bool = False):
        """处理券商废单/撤单时的账本回滚，确保本地数据与柜台一致"""
        pos = self._get_position_info()
        total_holdings = pos["available_shares"] + pos["locked_shares"]
        now_str = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        
        with get_db_connection() as conn:
            if action == "BUY":
                new_locked = max(0, pos["locked_shares"] - shares)
                # 仅全撤时回滚网格档位
                new_tranche = pos["tranche_count"]
                if is_full_cancel:
                    new_tranche = max(0, pos["tranche_count"] - 1)
                    
                new_total = pos["available_shares"] + new_locked
                new_avg = 0.0
                if new_total > 0:
                    new_avg = max(0.0, ((total_holdings * pos["avg_cost"]) - cost) / new_total)
                    
                new_allocated_cash = pos.get("allocated_cash", 100000.0) + cost
                    
                conn.execute("""
                    UPDATE position_manager
                    SET locked_shares = ?, tranche_count = ?, avg_cost = ?, allocated_cash = ?, last_update_time = ?
                    WHERE ticker = ?
                """, (new_locked, new_tranche, new_avg, new_allocated_cash, now_str, self.ticker))
                
            elif "SELL" in action:
                new_avail = pos["available_shares"] + shares
                new_allocated_cash = pos.get("allocated_cash", 100000.0) - proceeds
                
                conn.execute("""
                    UPDATE position_manager
                    SET available_shares = ?, allocated_cash = ?, last_update_time = ?
                    WHERE ticker = ?
                """, (new_avail, new_allocated_cash, now_str, self.ticker))
                
                if action == "SELL_ALL":
                    self.has_liquidated_after_hours = False

        # 状态机防抖锁重置
        self.daily_lock = lock_after_rollback

    def _update_sell_position(self, shares_reduced: int, is_clear: bool = False, proceeds: float = 0.0):
        """记录减仓状态，必须从 available_shares 中扣除"""
        pos = self._get_position_info()
        new_allocated_cash = pos.get("allocated_cash", 100000.0) + proceeds
        now_str = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        
        with get_db_connection() as conn:
            if is_clear:
                conn.execute('''
                    UPDATE position_manager
                    SET available_shares = 0, allocated_cash = ?, tranche_count = 0, last_update_time = ?
                    WHERE ticker = ?
                ''', (new_allocated_cash, now_str, self.ticker))
            else:
                new_available = max(0, pos["available_shares"] - shares_reduced)
                # 清半仓时，直接将网格档位重置为 1，代表回归底仓状态
                new_tranche = 1
                conn.execute('''
                    UPDATE position_manager
                    SET available_shares = ?, allocated_cash = ?, tranche_count = ?, last_update_time = ?
                    WHERE ticker = ?
                ''', (new_available, new_allocated_cash, new_tranche, now_str, self.ticker))

    def _clear_position(self, proceeds: float = 0.0):
        pos = self._get_position_info()
        new_allocated_cash = pos.get("allocated_cash", 100000.0) + proceeds
        now_str = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        with get_db_connection() as conn:
            conn.execute('''
                UPDATE position_manager
                SET available_shares = 0, allocated_cash = ?, tranche_count = 0, last_update_time = ?
                WHERE ticker = ?
            ''', (new_allocated_cash, now_str, self.ticker))

    def update(self, tick_time: str, current_price: float, current_bias: float, yesterday_ma20: float, is_risk_off: bool, current_vwap: float = 0.0, current_cash: float = 0.0, total_asset: float = 0.0, **kwargs) -> Dict[str, Any]:
        """
        [Level-1 极速版] 接收 3s 级实时 Tick 数据，执行微观极值逻辑。
        """
        # 1. 内存级短路拦截：纳秒级开销，阻断 99% 的无效 Tick 处理
        if self.daily_lock:
            return {"action": "HOLD", "reason": "Daily lock active"}

        # 2. 物理断层防守：除权/折算隔离 (T+1 释放)
        if getattr(self, "is_corporate_action", False):
            pos_info = self._get_position_info()
            avail = pos_info["available_shares"]
            if avail > 0:
                gap = getattr(self, "corporate_action_gap", 0.0)
                logger.critical(f"[风控拦截] 检测到 {self.ticker} 除权/折算 (跌幅 {gap*100:.2f}%)，锁定权限等待清算")
                new_locked = pos_info["locked_shares"] + avail
                now_str = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
                with get_db_connection() as conn:
                    conn.execute('UPDATE position_manager SET available_shares = 0, locked_shares = ?, last_update_time = ? WHERE ticker = ?', 
                                (new_locked, now_str, self.ticker))
                self.daily_lock = True
            return {"action": "HOLD", "reason": "Corporate action freeze active"}

        # 3. 宏观风控：全局 RISK_OFF 强平可用仓位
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

        # --- 提取当前账本状态 ---
        pos = self._get_position_info()
        tranche = pos["tranche_count"]
        available_shares = pos["available_shares"]
        avg_cost = pos["avg_cost"]
        max_roi = pos["max_roi"]
        
        # 4. 动态 ROI 追踪与落盘削峰
        # 防抖：只有当 ROI 突破历史最高点且增幅 > 0.2% 时才落盘，防止 3s Tick 造成 WAL 文件暴涨
        position_roi = (current_price / avg_cost) - 1 if avg_cost > 0 else 0.0
        if position_roi > max_roi and avg_cost > 0:
            if position_roi - max_roi > 0.002: 
                max_roi = position_roi
                with get_db_connection() as conn:
                    conn.execute("UPDATE position_manager SET max_roi = ? WHERE ticker = ?", (max_roi, self.ticker))

        # 5. 向上极值止盈逻辑（双轨判定：BIAS 极值 或 移动回撤止盈）
        is_bias_trigger = current_bias > self.sell_threshold
        
        is_roi_trailing_trigger = False
        if tranche >= 1 and max_roi > self.roi_take_profit:
            # 极值回撤 > 5% 触发移动止盈
            if (max_roi - position_roi) > 0.05:
                is_roi_trailing_trigger = True
        
        if is_bias_trigger or is_roi_trailing_trigger:
            trigger_reason = "BIAS_TRIGGER" if is_bias_trigger else "ROI_TRAILING_TRIGGER"
            if available_shares > 0:
                self.daily_lock = True
                
                # 网格 >= 2 且仓位充沛时执行半仓止盈
                if tranche >= 2 and available_shares >= 200:
                    shares_to_sell = (int(available_shares * 0.5) // 100) * 100
                    if shares_to_sell > 0:
                        trade_val = shares_to_sell * current_price
                        proceeds = trade_val - max(trade_val * 0.5 / 10000, 5.0)
                        self._update_sell_position(shares_to_sell, is_clear=False, proceeds=proceeds)
                        return {
                            "action": "SELL_PARTIAL", "ticker": self.ticker, 
                            "shares": shares_to_sell, 
                            "reason": f"[{trigger_reason}] 向上极值触发半仓止盈", 
                            "proceeds": proceeds, "is_win": current_price > avg_cost
                        }
                        
                # 否则执行全可用仓位止盈
                trade_val = available_shares * current_price
                proceeds = trade_val - max(trade_val * 0.5 / 10000, 5.0)
                self._clear_position(proceeds=proceeds)
                return {
                    "action": "SELL_ALL", "ticker": self.ticker, 
                    "reason": f"[{trigger_reason}] 向上极值触发全仓止盈", 
                    "shares_sold": available_shares, "proceeds": proceeds, 
                    "is_win": current_price > avg_cost
                }
            else:
                # 触发止盈但无可用仓 (可能是 T0 建仓当日)
                pass 

        # 6. 向下极值建仓逻辑 (Arm / Fire 机制)
        dynamic_thresholds = self.tranche_config.get_dynamic_thresholds(self.vol_scalar)
        current_target_threshold = dynamic_thresholds[tranche] if tranche < 3 else None
        
        if current_target_threshold is not None:
            # 解析 3s Tick 的时间戳 (格式兼容 YYYYMMDDHHMMSS)
            today_date_str = tick_time[:8]
            time_hm_str = tick_time[8:14] if len(tick_time) >= 14 else tick_time.replace(":", "")[-6:]

            # 6.1 冷却期校验 (内存级判定，绝对阻断网络 I/O)
            cooldown_passed = True
            last_buy = pos["last_buy_date"]
            if last_buy:
                try:
                    # 优先使用 xtdata 本地内存数据切片
                    k_data = xtdata.get_market_data_ex(["close"], [self.ticker], period="1d", count=20)
                    if self.ticker in k_data and not k_data[self.ticker].empty:
                        k_index = [int(d) for d in k_data[self.ticker].index]
                        last_buy_int, today_int = int(last_buy), int(today_date_str)
                        days_passed = sum(1 for d in k_index if last_buy_int < d <= today_int)
                    else:
                        raise ValueError("xtdata miss")
                except Exception:
                    # 降级调用 lru_cache 缓存的日历数据
                    cal_df = get_cached_calendar()
                    mask = (cal_df['trade_date'] >= last_buy) & (cal_df['trade_date'] <= today_date_str)
                    days_passed = len(cal_df[mask]) - 1
                    
                if days_passed < self.dynamic_cooldown_days:
                    cooldown_passed = False

            # 6.2 武装 (Arm): 触价 + 冷却期通过
            if not self.tranche_armed.get(tranche, False):
                if current_bias <= current_target_threshold and cooldown_passed:
                    self.tranche_armed[tranche] = True
                    logger.info(f"[{self.ticker}] 触及 T{tranche} 阈值 ({current_target_threshold*100}%)，武装态激活。等待右侧/尾盘释放。")
            
            # 6.3 开火 (Fire): 武装已激活，等待高频确认
            if self.tranche_armed.get(tranche, False):
                fire_triggered = False
                fire_reason = ""
                absolute_target_price = yesterday_ma20 * (1 + current_target_threshold)
                
                # 条件 A: Level-1 现价上穿 Level-1 盘中均价 (防假确立，开盘前15分钟不进行VWAP确认)
                if current_vwap > 0 and current_price > current_vwap and time_hm_str >= "094500":
                    fire_triggered, fire_reason = True, "右侧VWAP确认"
                # 条件 B: 尾盘绝对兜底线触达
                elif time_hm_str >= "143000" and current_price <= absolute_target_price:
                    fire_triggered, fire_reason = True, "尾盘保底触达"

                if fire_triggered:
                    isolated_equity = pos.get("allocated_cash", 100000.0) + (pos["available_shares"] + pos["locked_shares"]) * current_price
                    target_amount = isolated_equity * (0.4 if tranche < 2 else 0.2)
                    target_amount = min(target_amount, pos.get("allocated_cash", 100000.0))
                    shares = calculate_etf_shares(target_amount, current_price)
                    
                    if shares > 0:
                        trade_val = shares * current_price
                        cost_of_this_trade = trade_val + max(trade_val * 0.5 / 10000, 5.0)
                        
                        # 状态扭转落盘
                        self.tranche_armed[tranche] = False
                        self._update_buy_position(shares, today_date_str, cost_of_this_trade)
                        self.daily_lock = True # 加锁，拦截当日后续所有 Tick
                        
                        logger.info(f"[{self.ticker}] 执行开火! (原因: {fire_reason}, 档位: {tranche})")
                        
                        return {
                            "action": "BUY", "ticker": self.ticker, 
                            "shares": shares, "price": round(current_price * 1.01, 3), # 吃单滑点补偿
                            "cost": cost_of_this_trade, "reason": f"[{fire_reason}] 网格档位 {tranche}"
                        }
        
        # 7. 无任何触发，静默释放
        return {"action": "HOLD"}
        
    def on_day_end(self):
        self.daily_lock = False
        self.has_liquidated_after_hours = False
        self.tranche_armed = {0: False, 1: False, 2: False}
            
        with get_db_connection() as conn:
            now_str = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
            conn.execute('''
                UPDATE position_manager
                SET available_shares = available_shares + locked_shares,
                    locked_shares = 0, last_update_time = ?
                WHERE ticker = ?
            ''', (now_str, self.ticker))
            
            # 零仓位数据兜底清理
            cursor = conn.cursor()
            cursor.execute('SELECT available_shares, locked_shares FROM position_manager WHERE ticker = ?', (self.ticker,))
            res = cursor.fetchone()
            if res and (res[0] + res[1] == 0):
                conn.execute('UPDATE position_manager SET tranche_count = 0, avg_cost = 0.0, max_roi = 0.0, last_buy_date = NULL WHERE ticker = ?', (self.ticker,))
    def adjust_fill(self, action: str, filled_shares: int, estimated_price: float, filled_price: float):
        """
        修正由于限价/市价吃单引发的滑点资金账本差额。
        通过异步队列调用，严防主交易循环阻塞。
        """
        if filled_shares <= 0 or abs(estimated_price - filled_price) < 0.0001:
            return
            
        pos = self._get_position_info()
        now_str = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        
        with get_db_connection() as conn:
            if action == "BUY":
                # 本地预扣了 estimated_price，实际成交 filled_price。退还或补扣差额。
                diff_cash = (estimated_price - filled_price) * filled_shares
                new_cash = pos.get("allocated_cash", 100000.0) + diff_cash
                
                # 同步纠偏持仓平均成本
                total_shares = pos["available_shares"] + pos["locked_shares"]
                new_avg_cost = pos["avg_cost"]
                if total_shares > 0:
                    total_cost = (pos["avg_cost"] * total_shares) - diff_cash
                    new_avg_cost = max(0.0, total_cost / total_shares)
                    
                conn.execute('''
                    UPDATE position_manager
                    SET allocated_cash = ?, avg_cost = ?, last_update_time = ?
                    WHERE ticker = ?
                ''', (new_cash, new_avg_cost, now_str, self.ticker))
                logger.info(f"[{self.ticker}] 账本滑点修正(买): 退补资金={diff_cash:.2f}, 新成本基准={new_avg_cost:.3f}")
                
            elif "SELL" in action:
                # 本地预增了 estimated_price，实际成交 filled_price。
                diff_cash = (filled_price - estimated_price) * filled_shares
                new_cash = pos.get("allocated_cash", 100000.0) + diff_cash
                
                conn.execute('''
                    UPDATE position_manager
                    SET allocated_cash = ?, last_update_time = ?
                    WHERE ticker = ?
                ''', (new_cash, now_str, self.ticker))
                logger.info(f"[{self.ticker}] 账本滑点修正(卖): 差额增益={diff_cash:.2f}")
                
if __name__ == "__main__":
    executor = TechWaveExecutor("159995.SZ")
    res = executor.update("20260101093100", 1.0, -0.05, 1.05, False)
    print(res)
