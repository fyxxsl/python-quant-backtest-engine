import os
import json
import time
import datetime
import logging
import threading
from xtquant.xttrader import XtQuantTrader, XtQuantTraderCallback
from xtquant import xtconstant
from xtquant.xttype import StockAccount
from xtquant import xtdata

# 本地策略库
from strategy import evaluate_factor_c, get_cached_calendar

# ==========================================
# 策略核心参数配置区域 (您可以自由修改)
# ==========================================
TICKERS = ["159995.SZ", "159558.SZ", "515880.SH"]
TRADE_AMOUNT_PER_TICKER = 100000.0  # 每次每个标的买入的固定金额 (元)

BUY_DROP_THRESHOLD = 0.99  # 买入跌幅阈值 (相对昨收 1%)
SELL_POP_THRESHOLD = 1.01  # 止盈涨幅阈值 (相对昨收 1%)

BUY_WINDOW_END = "100000"   # 早盘开仓截止时间 (10:00:00)
SELL_WINDOW_END = "100000"  # 止盈检查截止时间 (10:00:00)
SELL_FORCE_TIME = "140000"  # 周四下午强制平仓时间 (14:00:00)

ACCOUNT_ID = os.getenv("QMT_ACCOUNT_ID", "YOUR_ACCOUNT_ID")                         # 您的资金账号
QMT_PATH = os.getenv("QMT_USERDATA_PATH", "./userdata_mini") # 您的 MiniQMT 路径

STATE_FILE = "state_weekly.json" # 本地状态存储文件
# ==========================================

# 日志配置
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(name)s - %(levelname)s - %(message)s')
logger = logging.getLogger("LiveWeekly")

class WeeklyTraderCallback(XtQuantTraderCallback):
    def __init__(self, engine):
        super().__init__()
        self.engine = engine

    def on_disconnected(self):
        logger.error("MiniQMT 交易服务器连接断开！")
        
    def on_stock_order(self, order):
        logger.info(f"[委托回报] {order.stock_code}: 状态: {order.order_status}, 报单价格: {order.price}, 报单数量: {order.order_volume}, 备注: {order.order_remark}")
        
    def on_stock_trade(self, trade):
        logger.info(f"[成交回报] {trade.stock_code}: 成交价: {trade.traded_price}, 成交量: {trade.traded_volume}, 备注: {trade.order_remark}")
        self.engine.process_trade(trade)

class LiveEngineWeekly:
    def __init__(self):
        self.acc = StockAccount(ACCOUNT_ID)
        session_id = int(time.time())
        self.xt_trader = XtQuantTrader(QMT_PATH, session_id)
        self.xt_trader.register_callback(WeeklyTraderCallback(self))
        self.state_lock = threading.RLock()
        self.orders_placed_today = set() # 防止重复下单的每日锁
        
        self.state = self.load_state()
        self.yesterday_closes = {}
        
    def load_state(self):
        if os.path.exists(STATE_FILE):
            with open(STATE_FILE, "r", encoding="utf-8") as f:
                return json.load(f)
        return {
            "current_week_num": -1,
            "weekly_veto": False,
            "tickers": {tk: {"has_bought_this_week": False, "buy_yesterday_close": 0.0, "holdings": 0} for tk in TICKERS}
        }
        
    def save_state(self):
        with self.state_lock:
            with open(STATE_FILE, "w", encoding="utf-8") as f:
                json.dump(self.state, f, indent=4)

    def process_trade(self, trade):
        # 仅处理 Weekly 策略产生的成交
        remark = trade.order_remark if trade.order_remark else ""
        if "早盘跌幅" in remark or "早盘冲高" in remark or "下午两点强制" in remark:
            tk = trade.stock_code
            vol = trade.traded_volume
            with self.state_lock:
                if tk not in self.state.get("tickers", {}):
                    return
                # 买入增加持仓，卖出减少持仓
                if trade.order_type == xtconstant.STOCK_BUY:
                    self.state["tickers"][tk]["holdings"] = self.state["tickers"][tk].get("holdings", 0) + vol
                    logger.info(f"[{tk}] 异步账单更新：增加持仓 {vol}，当前总持仓 {self.state['tickers'][tk]['holdings']}")
                elif trade.order_type == xtconstant.STOCK_SELL:
                    new_vol = max(0, self.state["tickers"][tk].get("holdings", 0) - vol)
                    self.state["tickers"][tk]["holdings"] = new_vol
                    logger.info(f"[{tk}] 异步账单更新：减少持仓 {vol}，当前总持仓 {new_vol}")
            # 保存到硬盘
            self.save_state()
            
    def init_qmt(self):
        logger.info("正在连接 QMT 交易端...")
        self.xt_trader.start()
        res = self.xt_trader.connect()
        if res != 0:
            raise RuntimeError(f"连接 QMT 失败，错误码: {res}")
        res = self.xt_trader.subscribe(self.acc)
        if res != 0:
            raise RuntimeError(f"订阅账号失败，错误码: {res}")
        logger.info("QMT 连接并订阅成功！")
        
        asset = self.xt_trader.query_stock_asset(self.acc)
        if asset:
            logger.info(f"账户可用资金: {asset.cash:.2f}")
            
    def update_daily_status(self):
        """开盘前/重启时，更新周状态和昨收价"""
        now = datetime.datetime.now()
        week_num = now.isocalendar()[1]
        
        if week_num != self.state["current_week_num"]:
            logger.info(f"新的一周开始 (第 {week_num} 周)，重置买入状态。")
            self.state["current_week_num"] = week_num
            self.state["weekly_veto"] = False
            for tk in TICKERS:
                old_holdings = self.state.get("tickers", {}).get(tk, {}).get("holdings", 0)
                self.state["tickers"][tk] = {"has_bought_this_week": False, "buy_yesterday_close": 0.0, "holdings": old_holdings}
            self.save_state()
            
        # 获取最新的日线数据，得到昨收价
        xtdata.download_history_data2(TICKERS, period="1d", start_time=(now - datetime.timedelta(days=10)).strftime("%Y%m%d"))
        for tk in TICKERS:
            df = xtdata.get_market_data_ex([], [tk], period="1d")
            if tk in df and not df[tk].empty:
                # 获取倒数第一天的收盘价，即为昨收价 (如果是开盘前)
                # 注意：盘中获取可能会把今天算成最后一天，所以需要根据前收盘价
                tick = xtdata.get_full_tick([tk])
                if tk in tick and 'lastClose' in tick[tk]:
                    self.yesterday_closes[tk] = tick[tk]['lastClose']
                else:
                    self.yesterday_closes[tk] = df[tk]['close'].iloc[-1]
            else:
                self.yesterday_closes[tk] = 0.0
                
    def evaluate_macro_firewall(self):
        """执行 T-1 宏观防火墙判断"""
        cal = get_cached_calendar()
        now = datetime.datetime.now()
        today_str = now.strftime("%Y%m%d")
        
        past_dates = cal[cal['trade_date'] < today_str]['trade_date']
        if past_dates.empty:
            return
            
        t_minus_1 = past_dates.iloc[-1]
        logger.info(f"执行宏观防火墙判断，T-1日期: {t_minus_1}")
        
        is_trap, trap_reason = evaluate_factor_c(t_minus_1)
        self.state["last_macro_reason"] = trap_reason
        
        if is_trap:
            if "抄底诱多" in trap_reason or "杠杆出逃" in trap_reason:
                if not self.state["weekly_veto"]:
                    logger.warning(f"防火墙拦截：{trap_reason}，进入周内封禁！")
                self.state["weekly_veto"] = True
        else:
            logger.info("防火墙状态正常，无预警。")
            
        self.save_state()

    def get_holdings(self, ticker):
        # 改造为：从本地 JSON 读取仓位，不再去查券商总仓位，实现策略物理隔离
        return self.state["tickers"].get(ticker, {}).get("holdings", 0)

    def print_daily_summary(self):
        now = datetime.datetime.now()
        weekday = now.weekday()
        week_str = ["周一", "周二", "周三", "周四", "周五", "周六", "周日"][weekday]
        
        logger.info(f"========== 今日盯盘策略汇总 ({week_str}) ==========")
        
        if self.state["weekly_veto"]:
            logger.info("【宏观状态】: 🔴 当前处于死扛封禁状态，全天禁止开新仓！")
        else:
            logger.info("【宏观状态】: 🟢 宏观准入许可，安全！")
            
        logger.info(f"  - 宏观数据详情: {self.state.get('last_macro_reason', '暂无详细数据')}")
            
        if weekday in [0, 1, 2]:
            logger.info("【微观策略】: 今日是买入日 (早盘跌 1% 抄底)。")
            for tk in TICKERS:
                has_bought = self.state["tickers"][tk]["has_bought_this_week"]
                holdings = self.get_holdings(tk)
                if has_bought or holdings > 0:
                    logger.info(f"  - [{tk}]: ⚠️ 本周已买入或当前有持仓，放弃今日建仓。")
                else:
                    yc = self.yesterday_closes.get(tk, 0)
                    target = yc * BUY_DROP_THRESHOLD
                    logger.info(f"  - [{tk}]: 盯盘中... 昨收={yc:.3f}, 跌穿 {target:.3f} 将触发建仓！")
        elif weekday == 3:
            logger.info("【微观策略】: 今日是卖出日 (早盘冲高 1% 止盈，下午2点清仓)。")
            for tk in TICKERS:
                holdings = self.get_holdings(tk)
                if holdings > 0:
                    yc = self.yesterday_closes.get(tk, 0)
                    target = yc * SELL_POP_THRESHOLD
                    logger.info(f"  - [{tk}]: 持仓 {holdings} 股，等待冲破 {target:.3f} 止盈！")
                else:
                    logger.info(f"  - [{tk}]: 当前无持仓，今日休息。")
        else:
            logger.info("【微观策略】: 今日是休息日 (周五至周日)，不进行任何交易。")
        logger.info("==================================================")

    def run(self):
        self.init_qmt()
        self.update_daily_status()
        self.evaluate_macro_firewall()
        
        self.print_daily_summary()
        logger.info("进入实时监控循环...")
        
        # 订阅全天 tick
        for tk in TICKERS:
            xtdata.subscribe_quote(tk, period='tick', start_time='', end_time='', count=0, callback=None)

        while True:
            now = datetime.datetime.now()
            time_str = now.strftime("%H%M%S")
            today_str = now.strftime("%Y%m%d")
            weekday = now.weekday()
            
            # 仅在交易时间段活跃 (开盘前5分钟为屏蔽期，避免高频剧烈波动滑点，9:35 - 15:00 活跃)
            if time_str < "093500" or time_str > "150500":
                time.sleep(10)
                continue
                
            tick_data = xtdata.get_full_tick(TICKERS)
            
            for tk in TICKERS:
                if tk not in tick_data:
                    continue
                price = tick_data[tk].get('lastPrice', 0)
                if price <= 0:
                    continue
                    
                holdings = self.get_holdings(tk)
                yesterday_close = self.yesterday_closes.get(tk, 0)
                
                # --- 周一至周三：买入逻辑 ---
                if weekday in [0, 1, 2]:
                    if self.state["weekly_veto"]:
                        continue # 宏观封禁中
                        
                    has_bought = self.state["tickers"][tk]["has_bought_this_week"]
                    if not has_bought and holdings == 0 and yesterday_close > 0:
                        if time_str < BUY_WINDOW_END and price <= yesterday_close * BUY_DROP_THRESHOLD:
                            # 触发买入
                            shares = int(TRADE_AMOUNT_PER_TICKER / price / 100) * 100
                            if shares > 0:
                                logger.warning(f"[{tk}] 触发买入信号！当前价: {price}, 昨收: {yesterday_close}, 目标股数: {shares}")
                                self.xt_trader.order_stock(self.acc, tk, xtconstant.STOCK_BUY, shares, xtconstant.FIX_PRICE, price, "LiveWeekly", "早盘跌幅超1%")
                                
                                # 更新状态 (持仓更新交由 process_trade 异步处理)
                                self.state["tickers"][tk]["has_bought_this_week"] = True
                                self.state["tickers"][tk]["buy_yesterday_close"] = yesterday_close
                                self.save_state()
                                
                # --- 周四：卖出逻辑 ---
                elif weekday == 3:
                    if holdings > 0:
                        buy_yc = self.state["tickers"][tk]["buy_yesterday_close"]
                        # 注意：回测中我们是以周三的昨收为基准(本周的yesterday_close)，但逻辑上以买入日的基准更好，这里兼容回测
                        target_pop_price = yesterday_close * SELL_POP_THRESHOLD
                        
                        # 早盘冲高卖出
                        if time_str < SELL_WINDOW_END and price >= target_pop_price:
                            order_key = f"{tk}_sell_pop_{today_str}"
                            if order_key not in self.orders_placed_today:
                                logger.warning(f"[{tk}] 触发冲高止盈！当前价: {price}, 目标价: {target_pop_price}, 持仓: {holdings}")
                                self.xt_trader.order_stock(self.acc, tk, xtconstant.STOCK_SELL, holdings, xtconstant.FIX_PRICE, price, "LiveWeekly", "早盘冲高1%")
                                self.orders_placed_today.add(order_key)
                                # 异步扣减在 process_trade 进行
                                time.sleep(2) # 避免重复下单
                            
                        # 下午2点强制卖出
                        elif time_str >= SELL_FORCE_TIME:
                            order_key = f"{tk}_sell_force_{today_str}"
                            if order_key not in self.orders_placed_today:
                                logger.warning(f"[{tk}] 触发强制平仓！当前价: {price}, 持仓: {holdings}")
                                self.xt_trader.order_stock(self.acc, tk, xtconstant.STOCK_SELL, holdings, xtconstant.FIX_PRICE, price, "LiveWeekly", "下午两点强制平仓")
                                self.orders_placed_today.add(order_key)
                                # 异步扣减在 process_trade 进行
                                time.sleep(2)
                            
            time.sleep(3) # 轮询间隔

if __name__ == "__main__":
    try:
        engine = LiveEngineWeekly()
        engine.run()
    except KeyboardInterrupt:
        logger.info("手动终止程序。")
