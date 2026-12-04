import time
import threading
import queue
import concurrent.futures
import datetime
import logging
import pandas as pd
from db_core import get_db_connection
from typing import Dict, Any
from xtquant import xtdata
from xtquant.xttrader import XtQuantTrader, XtQuantTraderCallback
from xtquant import xttype
from xtquant import xtconstant

import strategy
import state_machine
import tech_execution
import data_engine
from strategy import get_cached_calendar
# 配置日志
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(name)s - %(levelname)s - %(message)s')
logger = logging.getLogger("LiveEngine")

class CriticalDataMissingError(Exception):
    pass

# 强制设置实盘模式，开启策略因子的实时下载功能
strategy.IS_BACKTEST = False

# 全局异步订单追踪映射表
pending_orders = {}
ORDER_LOCK = threading.RLock()
rollback_queue = queue.Queue()
trade_queue = queue.Queue()

class MyXtQuantTraderCallback(XtQuantTraderCallback):
    def __init__(self, executors: Dict[str, Any]):
        super().__init__()
        self.executors = executors

    def on_disconnected(self):
        try:
            logger.error("MiniQMT 交易服务器连接断开！")
        except Exception as e:
            logger.error(f"回调线程异常: {e}", exc_info=True)
        
    def on_stock_trade(self, trade):
        try:
            seq = trade.order_id
            with ORDER_LOCK:
                found = seq in pending_orders
                
            if not found:
                def _retry():
                    try:
                        for _ in range(30):
                            time.sleep(0.1)
                            with ORDER_LOCK:
                                if seq in pending_orders:
                                    self._process_stock_trade(trade)
                                    return
                        logger.error(f"on_stock_trade 回调同步超时，在 pending_orders 中未找到 seq={seq}")
                    except Exception as e:
                        logger.error(f"重试线程异常: {e}", exc_info=True)
                threading.Thread(target=_retry, daemon=True).start()
            else:
                self._process_stock_trade(trade)
        except Exception as e:
            logger.error(f"回调线程异常: {e}", exc_info=True)
    
    def _process_stock_trade(self, trade):
        try:
            logger.info(f"实际成交回报 [标的={trade.stock_code}]: 成交量={trade.traded_volume}, 成交价={trade.traded_price}, 编号={trade.order_id}")
            seq = trade.order_id
            with ORDER_LOCK:
                if seq in pending_orders:
                    info = pending_orders[seq]
                    trade_queue.put({
                        "ticker": trade.stock_code,
                        "action": info["action"],
                        "traded_volume": trade.traded_volume,
                        "traded_price": trade.traded_price,
                        # 兼容提取锚定价格，若无则使用实际成交价兜底
                        "estimated_price": info.get("estimated_price", trade.traded_price)
                    })
        except Exception as e:
            logger.error(f"处理成交回报内部异常: {e}", exc_info=True)

    def _process_stock_order(self, order):
        try:
            logger.info(f"委托状态更新 [标的={order.stock_code}]: 状态={order.order_status}, 报单数量={order.order_volume}, 已成数量={order.traded_volume}, 编号={order.order_id}")
            seq = order.order_id
            with ORDER_LOCK:
                if seq in pending_orders:
                    # 54=ORDER_JUNK, 52=ORDER_CANCELED, 53=ORDER_PART_SUCC_CANCEL
                    if order.order_status in [xtconstant.ORDER_JUNK, xtconstant.ORDER_CANCELED, xtconstant.ORDER_PARTSUCC_CANCEL]:
                        unfilled_shares = order.order_volume - order.traded_volume
                        if unfilled_shares > 0:
                            info = pending_orders[seq]
                            tk = info["ticker"]
                            action = info["action"]
                            cost_pro_rata = info["cost"] * (unfilled_shares / info["shares"]) if info["shares"] > 0 else 0.0
                            proceeds_pro_rata = info.get("proceeds", 0.0) * (unfilled_shares / info["shares"]) if info["shares"] > 0 else 0.0
                            is_full_cancel = (unfilled_shares == info["shares"])
                            logger.warning(f"异步回滚触发 [标的={tk}]: 订单被拒或撤销 (状态={order.order_status})，回滚未成交数量={unfilled_shares} (全撤={is_full_cancel})")
                            if tk in self.executors:
                                if action == "BUY":
                                    rollback_queue.put({"ticker": tk, "action": action, "shares": unfilled_shares, "is_full_cancel": is_full_cancel, "cost": cost_pro_rata, "proceeds": 0.0, "lock_after_rollback": True})
                                else:
                                    rollback_queue.put({"ticker": tk, "action": action, "shares": unfilled_shares, "is_full_cancel": is_full_cancel, "cost": 0.0, "proceeds": proceeds_pro_rata, "lock_after_rollback": True})
                        pending_orders.pop(seq, None)
        except Exception as e:
            logger.error(f"回调内部异常: {e}", exc_info=True)
        
    def on_stock_trade(self, trade):
        try:
            logger.info(f"实际成交回报 [标的={trade.stock_code}]: 成交量={trade.traded_volume}, 成交价={trade.traded_price}, 编号={trade.order_id}")
            seq = trade.order_id
            with ORDER_LOCK:
                if seq in pending_orders:
                    info = pending_orders[seq]
                    trade_queue.put({
                        "ticker": trade.stock_code,
                        "action": info["action"],
                        "traded_volume": trade.traded_volume,
                        "traded_price": trade.traded_price,
                        "estimated_price": info.get("estimated_price", trade.traded_price)
                    })
        except Exception as e:
            logger.error(f"回调线程异常: {e}", exc_info=True)
        
    def on_order_error(self, order_error):
        try:
            seq = order_error.order_id
            with ORDER_LOCK:
                found = seq in pending_orders
                
            if not found:
                def _retry():
                    try:
                        for _ in range(30):
                            time.sleep(0.1)
                            with ORDER_LOCK:
                                if seq in pending_orders:
                                    self._process_order_error(order_error)
                                    return
                        logger.error(f"on_order_error 回调同步超时，在 pending_orders 中未找到 seq={seq}")
                    except Exception as e:
                        logger.error(f"重试线程异常: {e}", exc_info=True)
                threading.Thread(target=_retry, daemon=True).start()
            else:
                self._process_order_error(order_error)
        except Exception as e:
            logger.error(f"回调线程异常: {e}", exc_info=True)

    def _process_order_error(self, order_error):
        try:
            logger.error(f"委托失败: {order_error.error_msg} (seq={order_error.order_id})")
            seq = order_error.order_id
            with ORDER_LOCK:
                if seq in pending_orders:
                    info = pending_orders[seq]
                    tk = info["ticker"]
                    action = info["action"]
                    shares = info["shares"]
                    cost = info["cost"]
                    proceeds = info.get("proceeds", 0.0)
                    logger.warning(f"异步回滚触发 [标的={tk}]: 发单通道直接打回，回滚全量数量={shares}")
                    if tk in self.executors:
                        if action == "BUY":
                            rollback_queue.put({"ticker": tk, "action": action, "shares": shares, "is_full_cancel": True, "cost": cost, "proceeds": 0.0, "lock_after_rollback": True})
                        else:
                            rollback_queue.put({"ticker": tk, "action": action, "shares": shares, "is_full_cancel": True, "cost": 0.0, "proceeds": proceeds, "lock_after_rollback": True})
                    pending_orders.pop(seq, None)
        except Exception as e:
            logger.error(f"回调内部异常: {e}", exc_info=True)

def is_trading_time():
    now = datetime.datetime.now().time()
    morning_start = datetime.time(9, 30)
    morning_end = datetime.time(11, 30)
    afternoon_start = datetime.time(13, 0)
    afternoon_end = datetime.time(15, 35)
    return (morning_start <= now <= morning_end) or (afternoon_start <= now <= afternoon_end)

def startup_position_check(xt_trader, acc, executors):
    logger.info("==== 执行系统启动初始同步: 账户与本地仓位资金核对 ====")
    try:
        asset = xt_trader.query_stock_asset(acc)
        total_allocated_cash = 0.0
        
        for tk, executor in executors.items():
            pos_info = executor._get_position_info()
            db_shares = pos_info["available_shares"] + pos_info["locked_shares"]
            allocated_cash = pos_info.get("allocated_cash", 100000.0)
            last_update = pos_info.get("last_update_time")
            last_buy = pos_info.get("last_buy_date") or "无"
            total_allocated_cash += allocated_cash
            
            logger.info(f"[{tk}] 数据库记录: 仓位={db_shares}, 标的可用现金池={allocated_cash:.2f}, 成本={pos_info['avg_cost']:.3f}, 更新时间={last_update}, 上次建仓时间={last_buy}")
            
            if last_update:
                try:
                    update_dt = datetime.datetime.strptime(last_update, "%Y-%m-%d %H:%M:%S")
                    now_dt = datetime.datetime.now()
                    
                    # 优先 xtdata，降级使用本地缓存日历，彻底剔除 akshare 网络请求
                    k_data = xtdata.get_market_data_ex(["close"], [tk], period="1d", count=15)
                    if tk in k_data and not k_data[tk].empty:
                        k_index = k_data[tk].index
                        update_date_int = int(update_dt.strftime("%Y%m%d"))
                        now_date_int = int(now_dt.strftime("%Y%m%d"))
                        bdays = sum(1 for d in k_index if update_date_int <= int(d) <= now_date_int)
                    else:
                        trade_cal = get_cached_calendar()
                        trade_cal['trade_date_dt'] = pd.to_datetime(trade_cal['trade_date']).dt.date
                        bdays = len(trade_cal[(trade_cal['trade_date_dt'] >= update_dt.date()) & (trade_cal['trade_date_dt'] <= now_dt.date())])
                        
                    if bdays > 2:
                        logger.warning(f"[{tk}] 注意：该标的仓位最后更新时间距今已超过1个交易日 ({last_update})，如果近期有交易，请核对是否发生状态停滞！")
                except Exception as e:
                    logger.debug(f"[{tk}] 仓位时间核对跳过: {e}")
            
        if asset:
            logger.info(f"QMT 账户真实可用资金: {asset.cash:.2f}")
            if total_allocated_cash > asset.cash:
                logger.warning(f"本地分配的标的现金池总和 ({total_allocated_cash:.2f}) 超过了账户真实可用资金 ({asset.cash:.2f})，可能存在跨标的透支或外部出金行为，请核对资金！")
    except Exception as e:
        logger.error(f"执行账户资金核对失败: {e}")
    logger.info("==========================================================")

class StaleDataError(Exception):
    pass

def validate_t_minus_1_cache(stock_list: list) -> bool:
    today_str = datetime.datetime.now().strftime("%Y%m%d")
    
    # 替换网络调用，直接读取本地日历
    trade_cal = get_cached_calendar()
    past_trade_dates = trade_cal[trade_cal['trade_date'] < today_str]['trade_date'].tolist()
    
    if not past_trade_dates:
        raise StaleDataError("无法从本地缓存获取历史交易日历")
        
    t_minus_1 = past_trade_dates[-1]
    
    for tk in stock_list:
        # 恢复使用前复权 (front) 计算，避免除权除息导致历史数据虚高
        data = xtdata.get_market_data_ex(["close"], [tk], period="1d", count=5, dividend_type='front')
        if tk not in data or data[tk].empty:
            raise StaleDataError(f"严重异常：本地完全缺失标的 {tk} 的K线数据缓存！请先运行盘前数据下载脚本。")
            
        df = data[tk]
        df = df[df.index.astype(str) < today_str]
        
        if df.empty:
            raise StaleDataError(f"严重异常：标的 {tk} 的本地缓存中没有任何有效的历史 K 线！")
            
        latest_date_in_cache = str(df.index[-1])
        if latest_date_in_cache != t_minus_1:
            raise StaleDataError(
                f"严重异常：缓存过时阻断！\n"
                f"标的: {tk}\n"
                f"系统认定的上一个有效交易日(T-1): {t_minus_1}\n"
                f"本地缓存的最新历史K线日期: {latest_date_in_cache}\n"
                f"请立即运行盘前历史日线下载脚本进行更新，否则禁止启动实盘买入！"
            )
    return True

def get_yesterday_ma20(ticker: str) -> float | None:
    """
    获取最新日线数据以计算昨日 MA20。
    """
    try:
        # 恢复使用前复权 (front)，否则发生拆分的 ETF 会因为历史不复权导致 MA20 畸高
        data = xtdata.get_market_data_ex(["high", "low", "close"], [ticker], period="1d", count=150, dividend_type='front')
        if ticker not in data or data[ticker].empty:
            return None
            
        df = data[ticker]
        today_str = datetime.datetime.now().strftime("%Y%m%d")
        df = df[df.index.astype(str) < today_str]
        
        if len(df) < 20:
            return None
            
        ma20_series = df['close'].rolling(20).mean()
        
        # 计算 14日 ATR 与 90日均值 ATR
        if len(df) > 1:
            prev_close = df['close'].shift(1)
            tr = pd.concat([
                df['high'] - df['low'],
                (df['high'] - prev_close).abs(),
                (df['low'] - prev_close).abs()
            ], axis=1).max(axis=1)
            
            atr_14 = tr.rolling(14).mean()
            atr_90_mean = atr_14.rolling(90).mean()
            
            if not pd.isna(atr_14.iloc[-1]):
                a14 = atr_14.iloc[-1]
                a90 = atr_90_mean.iloc[-1] if not pd.isna(atr_90_mean.iloc[-1]) else float('nan')
                vol_scalar = max(1.0, float(a14/a90)) if a90 > 0 else 1.0
                cooldown_days = max(3, min(7, int(3 * vol_scalar)))
                logger.info(f"[{ticker}] 波动率指标: 14日ATR={a14:.3f}, 90日均值ATR={a90:.3f}, 最终波动率倍数={vol_scalar:.2f}, 当前建仓冷却期={cooldown_days}天")

        if len(ma20_series) >= 1:
            return ma20_series.iloc[-1]
    except Exception as e:
        logger.error(f"计算 {ticker} 的 MA20 失败: {e}")
    return None

def run_live_loop():
    # MiniQMT 配置
    path = os.getenv("QMT_USERDATA_PATH", "./userdata_mini")
    session_id = int(time.time())
    xt_trader = XtQuantTrader(path, session_id)
    
    # 账号配置
    account_id = os.getenv("QMT_ACCOUNT_ID", "YOUR_ACCOUNT_ID")
    acc = xttype.StockAccount(account_id)
    
    target_pool = ["159995.SZ", "159558.SZ", "515880.SH"]
    # 实例化执行器
    executors = {tk: tech_execution.TechWaveExecutor(tk) for tk in target_pool}
    
    callback = MyXtQuantTraderCallback(executors)
    xt_trader.register_callback(callback)
    
    logger.info("正在启动 MiniQMT 交易终端环境...")
    xt_trader.start()
    
    connect_result = xt_trader.connect()
    if connect_result != 0:
        logger.error(f"MiniQMT 连接失败, 错误码: {connect_result}")
        return
        
    subscribe_result = xt_trader.subscribe(acc)
    if subscribe_result != 0:
        logger.error(f"订阅账号失败, 错误码: {subscribe_result}")
        return

    logger.info("MiniQMT 交易端连接成功，全自动实盘引擎启动！")
    
    # 初始化本地数据库结构
    for tk, executor in executors.items():
        executor._init_db()
    data_engine.init_db()
    evaluator = state_machine.StateEvaluator()
    evaluator._init_db()
    
    # 订阅 tick 级全推行情
    for tk in target_pool:
        xtdata.subscribe_quote(tk, period='tick')
        
    # --- 启动时强制同步一次最新宏观数据与因子状态 ---
    # 防范用户由于未在昨日 15:05 保持程序运行，而导致本地因子状态滞后
    logger.info("==== 执行系统启动初始同步: 宏观数据与因子状态检查 ====")
    is_risk_off_today = False
    try:
        with get_db_connection() as conn:
            cursor = conn.cursor()
            cursor.execute("SELECT is_risk_off FROM system_state ORDER BY trade_date DESC LIMIT 1")
            res = cursor.fetchone()
            if res is not None:
                is_risk_off_today = bool(res[0])
    except Exception as e:
        logger.warning(f"无法读取本地系统缓存状态: {e}")

    try:
        data_engine.full_update(45)  # 回溯检查最近45天（确保有大于20个交易日算MA20），确保数据被补齐
        
        import akshare as ak
        trade_cal = ak.tool_trade_date_hist_sina()
        trade_cal['trade_date'] = pd.to_datetime(trade_cal['trade_date']).dt.strftime('%Y%m%d')
        today_str = datetime.datetime.now().strftime("%Y%m%d")
        past_dates = trade_cal[trade_cal['trade_date'] < today_str]['trade_date'].tolist()
        
        if len(past_dates) < 3:
            raise CriticalDataMissingError("无法获取足够的历史交易日历")
            
        t_minus_1 = past_dates[-1]
        t_minus_3 = past_dates[-3]
        
        with get_db_connection() as conn:
            cursor = conn.cursor()
            cursor.execute('''
                SELECT date FROM market_data 
                WHERE date >= ? AND date <= ?
                GROUP BY date 
                HAVING COUNT(margin_balance) >= 3 AND COUNT(liquidity_share) > 0
            ''', (t_minus_3, t_minus_1))
            valid_dates = cursor.fetchall()
            
            if len(valid_dates) < 3:
                logger.warning(f"检测到 T-1至T-3 ({t_minus_3} 到 {t_minus_1}) 历史数据残缺，触发自动强制回填...")
                data_engine.force_backfill_historical_data()
                
                # 回填完成后再次校验
                cursor.execute('''
                    SELECT date FROM market_data 
                    WHERE date >= ? AND date <= ?
                    GROUP BY date 
                    HAVING COUNT(margin_balance) >= 3 AND COUNT(liquidity_share) > 0
                ''', (t_minus_3, t_minus_1))
                valid_dates = cursor.fetchall()
                
                if len(valid_dates) < 3:
                    raise CriticalDataMissingError(f"严重错误：强制回填后，T-1至T-3 ({t_minus_3} 到 {t_minus_1}) 历史数据依然残缺。绝对禁止启动引擎！")
                
        init_today_str = t_minus_1
        
        init_is_risk_off, init_detail_msg = evaluator.evaluate(init_today_str)
        is_risk_off_today = init_is_risk_off
        logger.info(f"系统启动初始宏观状态: {'RISK_OFF(避险)' if init_is_risk_off else 'RISK_ON(可持仓)'}")
        logger.info(f"系统启动初始因子明细: {init_detail_msg}")
    except CriticalDataMissingError as ce:
        logger.critical(str(ce))
        raise
    except Exception as e:
        logger.error(f"启动初始同步遭遇异常 (可能因为网络断开或上游接口限制)，将沿用本地最后一次缓存状态: {e}")
    logger.info("==========================================================")
    
    startup_position_check(xt_trader, acc, executors)
    
    logger.info("==== 执行系统启动初始同步: 本地 K 线缓存新鲜度校验 ====")
    try:
        validate_t_minus_1_cache(target_pool)
        logger.info("本地 K 线缓存校验通过，所有标的已对齐 T-1。")
    except StaleDataError as e:
        logger.critical(str(e))
        raise
        
    logger.info("==== 执行系统启动初始同步: 标的 MA20 基准测算 ====")
    daily_ma20_cache = {}
    for tk in target_pool:
        ma20_val = get_yesterday_ma20(tk)
        if ma20_val:
            daily_ma20_cache[tk] = ma20_val
            logger.info(f"[{tk}] 当前系统认定的 MA20 基准价格: {ma20_val:.3f}")
        else:
            logger.warning(f"[{tk}] 无法获取 MA20 基准价格，请检查数据源")
            
    logger.info("==== 执行系统启动初始同步: 网格阶段与今日建仓预告 ====")
    for tk in target_pool:
        ma20_val = daily_ma20_cache.get(tk)
        if ma20_val:
            exe = executors[tk]
            pos = exe._get_position_info()
            tranche = pos.get("tranche_count", 0)
            vol_scalar = exe.vol_scalar
            dyn_threshs = exe.tranche_config.get_dynamic_thresholds(vol_scalar)
            
            if tranche < 3:
                target_bias = dyn_threshs[tranche]
                target_price = ma20_val * (1 + target_bias)
                logger.info(f"[{tk}] 当前网格阶段: T{tranche}, 今日需跌至乖离率 {target_bias*100:.2f}% (约 {target_price:.3f} 元) 才会触发建仓")
            else:
                logger.info(f"[{tk}] 当前网格阶段: T{tranche} (满仓), 今日无后续建仓计划")
            
    has_run_post_market = False
    has_run_macro_eval = False
    last_processed_tick_time = {tk: "" for tk in target_pool}
    
    logger.info("==== 系统初始化完成，引擎进入实盘行情监听轮询状态... ====")
    
    while True:
        try:
            while True:
                try:
                    task = rollback_queue.get_nowait()
                    tk_task = task["ticker"]
                    if tk_task in executors:
                        executors[tk_task].rollback_trade(
                            task["action"], task["shares"], is_full_cancel=task["is_full_cancel"],
                            cost=task["cost"], proceeds=task["proceeds"], lock_after_rollback=task["lock_after_rollback"]
                        )
                except queue.Empty:
                    break
                    
            while True:
                try:
                    trade_info = trade_queue.get_nowait()
                    tk_trade = trade_info["ticker"]
                    if tk_trade in executors:
                        executors[tk_trade].adjust_fill(
                            trade_info["action"], trade_info["traded_volume"],
                            trade_info["estimated_price"], trade_info["traded_price"]
                        )
                except queue.Empty:
                    break

            now = datetime.datetime.now()
            current_time = now.time()
            
                        # 1. 宏观评估触发逻辑 (15:05)
            if current_time >= datetime.time(15, 5) and not has_run_macro_eval:
                logger.info("进入盘后定价交易时段，启动非阻塞宏观状态深度更新...")
                has_run_macro_eval = True
                
                def async_macro_eval(ev):
                    data_engine.full_update(1)
                    eval_date_str = (datetime.datetime.now() - datetime.timedelta(days=1)).strftime("%Y%m%d")
                    try:
                        with get_db_connection() as conn:
                            cursor = conn.cursor()
                            cursor.execute("SELECT date FROM market_data GROUP BY date HAVING COUNT(margin_balance) >= 3 AND COUNT(liquidity_share) > 0 ORDER BY date DESC LIMIT 1")
                            res = cursor.fetchone()
                            if res and res[0]:
                                eval_date_str = res[0]
                    except Exception as e:
                        pass
                    return ev.evaluate(eval_date_str)
                
                def macro_eval_callback(future):
                    nonlocal is_risk_off_today
                    try:
                        exc = future.exception()
                        if exc:
                            logger.error(f"宏观评估线程异常: {exc}", exc_info=exc)
                            return
                        if datetime.datetime.now().time() > datetime.time(15, 30):
                            logger.warning("宏观评估线程执行过久，触发跨时段污染保护，丢弃结果。")
                            return
                        res_is_risk_off, detail = future.result()
                        is_risk_off_today = res_is_risk_off
                        logger.info(f"宏观状态异步更新完成: {'RISK_OFF(避险清仓)' if is_risk_off_today else 'RISK_ON(可持仓)'}. {detail}")
                    except Exception as e:
                        logger.error(f"回调处理异常: {e}", exc_info=True)
                
                executor = concurrent.futures.ThreadPoolExecutor(max_workers=1)
                future = executor.submit(async_macro_eval, evaluator)
                future.add_done_callback(macro_eval_callback)
                executor.shutdown(wait=False)
                
            # 1.5 彻底结算与系统休眠 (15:35)
            if current_time >= datetime.time(15, 35) and not has_run_post_market:
                for tk, executor in executors.items():
                    executor.on_day_end()
                has_run_post_market = True
                logger.info("日结物理清仓与结算完成，释放账本锁，系统休眠等待次日开盘...")
                
            # 2. 午夜重置执行锁 (边缘触发，且从数据库恢复真实状态)
            if datetime.time(8, 30) <= current_time <= datetime.time(9, 25) and has_run_post_market:
                has_run_post_market = False
                has_run_macro_eval = False
                logger.info("系统跨日状态清理完毕，尝试从数据库恢复最新宏观风控状态...")
                try:
                    with get_db_connection() as conn:
                        cursor = conn.cursor()
                        cursor.execute("SELECT is_risk_off FROM system_state ORDER BY trade_date DESC LIMIT 1")
                        res = cursor.fetchone()
                        if res is not None:
                            is_risk_off_today = bool(res[0])
                            logger.info(f"跨日恢复成功: 继承宏观状态 -> {'RISK_OFF' if is_risk_off_today else 'RISK_ON'}")
                except Exception as e:
                    logger.warning(f"跨日读取本地宏观风控状态异常: {e}")
                
                # 每天盘前强制更新一次 MA20 缓存
                for tk in target_pool:
                    ma20_val = get_yesterday_ma20(tk)
                    if ma20_val:
                        daily_ma20_cache[tk] = ma20_val
                        
                        exe = executors[tk]
                        exe.vol_scalar = tech_execution.calculate_volatility_scalar(tk)
                        exe.dynamic_cooldown_days = max(3, min(7, int(3 * exe.vol_scalar)))
                        
                        pos = exe._get_position_info()
                        tranche = pos.get("tranche_count", 0)
                        dyn_threshs = exe.tranche_config.get_dynamic_thresholds(exe.vol_scalar)
                        if tranche < 3:
                            target_bias = dyn_threshs[tranche]
                            target_price = ma20_val * (1 + target_bias)
                            logger.info(f"[{tk}] 盘前网格: T{tranche}, 今日需跌至乖离率 {target_bias*100:.2f}% (约 {target_price:.3f} 元) 才会触发建仓")
                        else:
                            logger.info(f"[{tk}] 盘前网格: T{tranche} (满仓), 今日无建仓计划")
            # 非交易时间直接阻塞，减少 CPU 空转
            if not is_trading_time():
                time.sleep(1)
                continue
                
            # 3. 交易时段轮询逻辑
            asset = xt_trader.query_stock_asset(acc)
            if not asset:
                continue
            cash, total_asset = asset.m_dCash, asset.m_dTotalAsset
            
            ticks = xtdata.get_full_tick(target_pool)
            
            for tk in target_pool:
                if tk not in ticks: continue
                last_price = float(ticks[tk].get('lastPrice', 0.0))
                if last_price <= 0: continue
                last_close = float(ticks[tk].get('lastClose', 0.0)) or last_price
                    
                # ---------------------------------------------------------
                # 新增：ETF 份额折算/除权物理断层硬拦截保护
                # ---------------------------------------------------------
                if last_close > 0 and current_time >= datetime.time(9, 30) and last_price > last_close * 0.3:
                    gap: float = (last_price / last_close) - 1.0
                    if gap < -0.21:
                        if not getattr(executors[tk], "is_corporate_action", False):
                            executors[tk].is_corporate_action = True
                            executors[tk].corporate_action_gap = gap
                            logger.critical(f"[{tk}] [风控拦截] 在 {current_time} 探测到异常除权断层，实际物理跌幅 {gap*100:.2f}%！已强制激活 Corporate Action Shield！")
                            
                limit_rate = 0.10
                limit_up = ticks[tk].get('limitUp', round(last_close * (1 + limit_rate), 3))
                limit_down = ticks[tk].get('limitDown', round(last_close * (1 - limit_rate), 3))
                    
                yesterday_ma20 = daily_ma20_cache.get(tk)
                if not yesterday_ma20:
                    continue
                    
                # ---------------------------------------------------------
                # 严格的 VWAP 零值溢出防御、量纲嗅探与 Tick_Time 格式归一化
                # ---------------------------------------------------------
                tick_data = ticks[tk]
                amount = tick_data.get('amount', 0.0)
                volume = tick_data.get('volume', 0.0)
                
                if volume > 0:
                    current_vwap = amount / volume
                    # 新增: VWAP 动态量纲嗅探。部分 QMT 客户端的 volume 为手，导致 amount/volume 被放大100倍
                    if current_vwap > last_price * 10:
                        current_vwap = current_vwap / 100.0
                else:
                    # 绝对禁止使用 0.0 导致下游买入条件错乱，强制使用最新价兜底
                    current_vwap = last_price 
                
                # 提取真实业务时间戳并归一化为 14 位 YYYYMMDDHHMMSS 字符串
                raw_time = tick_data.get('time', 0)
                try:
                    if isinstance(raw_time, (int, float)) and raw_time > 1000000000000:
                        # 兼容部分券商返回 13 位毫秒 Epoch 时间戳

                        tick_dt = datetime.datetime.fromtimestamp(raw_time / 1000.0)
                        tick_time_str = tick_dt.strftime("%Y%m%d%H%M%S")
                    else:
                        tick_time_str = str(raw_time).strip()
                        if len(tick_time_str) < 14:
                            tick_time_str = now.strftime("%Y%m%d%H%M%S")
                except Exception:
                    tick_time_str = now.strftime("%Y%m%d%H%M%S")
                    

                # 发单旁路过滤器 (14:57:00 - 15:05:00) 提前至源头
                if datetime.time(14, 57) <= current_time < datetime.time(15, 5):
                    logger.debug(f"[{tk}] 进入集合竞价及清算静默期，跳过微观信号计算。")
                    continue
                    
                current_bias = (last_price / yesterday_ma20) - 1
                t_str = now.strftime("%Y%m%d%H%M%S")
                
                # 盘后定价清仓执行逻辑 (15:05:00 - 15:30:00)
                if datetime.time(15, 5) <= current_time <= datetime.time(15, 30):
                    if is_risk_off_today:
                        cancel_seqs = []
                        with ORDER_LOCK:
                            for seq, info in pending_orders.items():
                                if info["ticker"] == tk and info["action"] != "SELL_ALL" and ("BUY" in info["action"] or "SELL" in info["action"]) and not info.get("cancel_sent"):
                                    cancel_seqs.append(seq)
                        for seq in cancel_seqs:
                            logger.info(f"[{tk}] 触发盘后避险强制兜底，正在撤销未决订单 seq={seq}")
                            xt_trader.cancel_order_stock(acc, seq)
                            with ORDER_LOCK:
                                if seq in pending_orders:
                                    pending_orders[seq]["cancel_sent"] = True
                            
                        pos_info = executors[tk]._get_position_info()
                        avail = pos_info.get('available_shares', 0)
                        if avail > 0 and not executors[tk].has_liquidated_after_hours:
                            trade_val = avail * last_price
                            fee = max(trade_val * 0.5 / 10000, 5.0)
                            proceeds = trade_val - fee
                            logger.info(f"========== 触发盘后清仓下单 [SELL_ALL] ==========")
                            logger.info(f"标的: {tk}, 数量={avail}股, 价格={last_price:.3f}")
                            seq = xt_trader.order_stock(
                                acc, tk, xtconstant.STOCK_SELL, avail, xtconstant.FIX_PRICE, 
                                last_price, 'TechWave', f'AfterHoursSell_{now.strftime("%H%M%S")}'
                            )
                            if seq > 0:
                                logger.info(f"盘后报单发送成功, 柜台编号(seq)={seq}")
                                with ORDER_LOCK:
                                    pending_orders[seq] = {
                                        "ticker": tk, "action": "SELL_ALL", "shares": avail, 
                                        "cost": 0.0, "proceeds": proceeds,
                                        "estimated_price": last_price  # 必须注入锚点价格
                                    }
                                executors[tk].has_liquidated_after_hours = True
                                executors[tk]._update_sell_position(avail, is_clear=True, proceeds=proceeds)
                            else:
                                logger.critical(f"盘后柜台拒单或发送失败 (seq={seq})")
                            logger.info(f"=============================================")
                    continue
                
                if tick_time_str == last_processed_tick_time[tk]:
                    continue
                last_processed_tick_time[tk] = tick_time_str
                
                # 喂给微观波段执行器判定
                signal = executors[tk].update(
                    tick_time_str, 
                    last_price, 
                    current_bias, 
                    yesterday_ma20,
                    is_risk_off_today,
                    current_vwap=current_vwap,
                    current_cash=cash, 
                    total_asset=total_asset
                )
                
                # 4. 信号映射与物理发单
                if signal and signal.get("action") in ["BUY", "SELL_PARTIAL", "SELL_ALL"]:
                    action = signal["action"]
                    reason = signal.get("reason", "无特定理由")
                    
                    pos_info = executors[tk]._get_position_info()
                    avail = pos_info.get('available_shares', 0)
                    locked = pos_info.get('locked_shares', 0)
                    total_pos = avail + locked
                    
                    if action == "BUY":
                        shares = signal.get("shares", signal.get("shares_bought", 0))
                        cost = signal.get("cost", 0.0)
                        if shares > 0:
                            order_price = round(last_price * 1.01, 3)
                            order_price = min(order_price, limit_up)  # 防穿涨停板
                            # 交易所规定单笔委托不能超过 100 万股，这里执行简单的切片拆单或截断
                            # 为了安全，我们单笔最大报 90 万股 (900000)
                            shares = min(shares, 900000)
                            
                            logger.info(f"========== 触发下单 [买入] ==========")
                            logger.info(f"标的: {tk}")
                            logger.info(f"市场状态: 现价={last_price:.3f}, 昨均线MA20={yesterday_ma20:.3f}, 乖离率={current_bias*100:.2f}%")
                            logger.info(f"下单理由: {reason}")
                            logger.info(f"订单信息: 限价买入, 报单价={order_price}, 数量={shares}股")
                            logger.info(f"当前仓位: 总计={total_pos}股 (可用={avail}, 锁定={locked})")
                            
                            seq = xt_trader.order_stock(
                                acc, tk, xtconstant.STOCK_BUY, shares, xtconstant.FIX_PRICE, 
                                order_price, 'TechWave', f'LiveBuy_{now.strftime("%H%M%S")}'
                            )
                            if seq > 0:
                                logger.info(f"报单发送成功, 柜台编号(seq)={seq}")
                                with ORDER_LOCK:
                                    pending_orders[seq] = {
                                        "ticker": tk, "action": action, "shares": shares, 
                                        "cost": cost, "proceeds": signal.get("proceeds", 0.0),
                                        "estimated_price": last_price # 记录本地预扣资金时的锚定价格
                                    }
                            else:
                                logger.critical(f"柜台拒单或发送失败 (seq={seq})，立即执行账本回滚！")
                                executors[tk].rollback_trade(action, shares, is_full_cancel=True, cost=cost)
                            logger.info(f"=====================================")
                    else:
                        shares = signal.get("shares_sold", signal.get("shares", 0))
                        if shares > 0:
                            order_price = round(last_price * 0.99, 3)
                            order_price = max(order_price, limit_down)  # 防穿跌停板
                            # 同理，卖出也受单笔 100 万股限制
                            shares = min(shares, 900000)
                            
                            logger.info(f"========== 触发下单 [{action}] ==========")
                            logger.info(f"标的: {tk}")
                            logger.info(f"市场状态: 现价={last_price:.3f}, 昨均线MA20={yesterday_ma20:.3f}, 乖离率={current_bias*100:.2f}%")
                            logger.info(f"下单理由: {reason}")
                            logger.info(f"订单信息: 限价卖出, 报单价={order_price}, 数量={shares}股")
                            logger.info(f"当前仓位: 总计={total_pos}股 (可用={avail}, 锁定={locked})")
                            
                            seq = xt_trader.order_stock(
                                acc, tk, xtconstant.STOCK_SELL, shares, xtconstant.FIX_PRICE, 
                                order_price, 'TechWave', f'LiveSell_{now.strftime("%H%M%S")}'
                            )
                            if seq > 0:
                                logger.info(f"报单发送成功, 柜台编号(seq)={seq}")
                                with ORDER_LOCK:
                                    pending_orders[seq] = {
                                    "ticker": tk, "action": action, "shares": shares, 
                                    "cost": 0.0, "proceeds": signal.get("proceeds", 0.0),
                                    "estimated_price": last_price # 记录本地预增资金时的锚定价格
                                }
                            else:
                                logger.critical(f"柜台拒单或发送失败 (seq={seq})，立即执行账本回滚！")
                                executors[tk].rollback_trade(action, shares, is_full_cancel=True, proceeds=signal.get("proceeds", 0.0))
                            logger.info(f"=====================================")
                            
            # 基础轮询频控防封
            time.sleep(1)
            
        except Exception as e:
            logger.error(f"实盘主循环遭遇异常中断，尝试自动恢复: {str(e)}", exc_info=True)
            time.sleep(5)  # 发生异常时退火 5 秒，防止死循环轰炸

if __name__ == "__main__":
    run_live_loop()
