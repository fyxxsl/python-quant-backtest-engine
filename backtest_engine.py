import os
import sqlite3
import pandas as pd
import logging
import time

try:
    import akshare as ak
    from xtquant import xtdata
except ImportError:
    pass

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(name)s - %(levelname)s - %(message)s')
logger = logging.getLogger("BacktestEngine")

PROJECT_DIR = os.path.dirname(__file__)
BACKTEST_DB_PATH = os.path.join(PROJECT_DIR, "backtest_data.db")

try:
    xtdata.data_dir = os.path.join(PROJECT_DIR, "data")
except NameError:
    pass

import data_engine
import strategy
import state_machine
import tech_execution

data_engine.DB_PATH = BACKTEST_DB_PATH
strategy.DB_PATH = BACKTEST_DB_PATH
strategy.IS_BACKTEST = True  # 回测模式下强制关闭因子的网络下载
state_machine.DB_PATH = BACKTEST_DB_PATH
tech_execution.DB_PATH = BACKTEST_DB_PATH

def init_backtest_db():
    logger.warning(f"Initializing isolated Backtest DB at: {BACKTEST_DB_PATH} (Retaining historical data)")
    # 不再 DROP TABLE，保留 market_data 使得增量更新生效
    # system_state 是幂等的，position_manager 会在每只标的开始前按 ticker DELETE 清空
    
    data_engine.init_db()
    evaluator = state_machine.StateEvaluator()
    evaluator._init_db()
    executor = tech_execution.TechWaveExecutor()
    executor._init_db()
    
    logger.info("隔离数据库环境重建完毕。")

def warmup_and_load_data(ticker: str):
    start_warmup = "20250901"
    end_date = "20260629"
    
    logger.info("Fetching Sina trade calendar...")
    trade_dates_df = ak.tool_trade_date_hist_sina()
    trade_dates_df['trade_date'] = pd.to_datetime(trade_dates_df['trade_date']).dt.strftime('%Y%m%d')
    
    logger.info(f"直接读取离线 {ticker} 1d 历史序列...")
    
    df_1d_raw = xtdata.get_market_data_ex(["close"], [ticker], period="1d", start_time=start_warmup, end_time=end_date, dividend_type='back')
    
    if ticker not in df_1d_raw or df_1d_raw[ticker].empty:
        logger.error(f"未获取到 {ticker} 行情数据，跳过该标的。")
        return [], pd.DataFrame()
        
    df_1d = df_1d_raw[ticker].copy()
    
    # 强制将索引转换为字符串，避免与 T_day (str) 匹配失败
    df_1d.index = df_1d.index.astype(str)
    
    # 获取 MA20，并使用 shift(1) 获取昨天的 MA20，防范未来函数
    df_1d['daily_ma20'] = df_1d['close'].rolling(20).mean()
    df_1d['yesterday_ma20'] = df_1d['daily_ma20'].shift(1)
    
    backtest_start = "20260101"
    trade_dates = trade_dates_df[
        (trade_dates_df['trade_date'] >= backtest_start) & 
        (trade_dates_df['trade_date'] <= end_date)
    ]['trade_date'].tolist()
    
    return trade_dates, df_1d

def run_single_backtest(ticker: str, trade_dates: list, df_1d: pd.DataFrame, initial_cash: float = 100000.0) -> dict:
    logger.info(f"========== 开始历史推演回测: {ticker} ==========")
    
    with sqlite3.connect(BACKTEST_DB_PATH) as conn:
        cursor = conn.cursor()
        cursor.execute("DELETE FROM position_manager WHERE ticker = ?;", (ticker,))
        conn.commit()
    
    cash = initial_cash
    daily_assets = []
    
    trades_won = 0
    trades_total = 0
    avg_cost = 0.0
    
    evaluator = state_machine.StateEvaluator()
    executor = tech_execution.TechWaveExecutor(ticker)
    
    COMMISSION_RATE = 0.5 / 10000
    
    for T_day in trade_dates:
        pos_info = executor._get_position_info()
        total_holdings = pos_info["available_shares"] + pos_info["locked_shares"]
        
        if T_day not in df_1d.index:
            asset_value = cash + (total_holdings * daily_assets[-1]['close_price'] if daily_assets else 0)
            daily_assets.append({'date': T_day, 'total_asset': asset_value, 'close_price': (daily_assets[-1]['close_price'] if daily_assets else 0)})
            continue
            
        # 1. 读取绝对安全的基准：昨天收盘决定的 MA20
        yesterday_ma20 = df_1d.loc[T_day, 'yesterday_ma20']
        if pd.isna(yesterday_ma20):
            # 无有效均线时跳过今日 1m 撮合，直接执行盘后结算
            close_px = df_1d.loc[T_day, 'close']
            daily_assets.append({'date': T_day, 'total_asset': cash + total_holdings * close_px, 'close_price': close_px})
            evaluator.evaluate(T_day)
            continue
            
        # 2. 内层循环：逐日读取当前 T_day 的 1m 切片
        logger.info(f"[{ticker}] 读取 {T_day} 的 1m 离线数据...")
        df_1m_raw = xtdata.get_market_data_ex(["close"], [ticker], period="1m", start_time=T_day, end_time=T_day, dividend_type='back')
        if ticker in df_1m_raw and not df_1m_raw[ticker].empty:
            df_1m_today = df_1m_raw[ticker].copy()
            df_1m_today.index = df_1m_today.index.astype(str)
            df_1m_today = df_1m_today.loc[df_1m_today.index.str.startswith(T_day)]
        else:
            df_1m_today = pd.DataFrame()
            
        for t_min, row in df_1m_today.iterrows():
            current_price = row['close']
            current_bias = (current_price / yesterday_ma20) - 1
            
            # 极值监控与执行 (若内部 daily_lock=True 会自动拦截)
            pos_info = executor._get_position_info()
            total_holdings = pos_info["available_shares"] + pos_info["locked_shares"]
            signal = executor.update(
                str(t_min), current_price, current_bias, 
                current_cash=cash, 
                total_asset=cash + total_holdings * current_price
            )
            action = signal.get("action", "HOLD")
            
            if action == "BUY":
                cost_of_trade = signal.get("cost", 0)
                if cost_of_trade > 0:
                    cash -= cost_of_trade
            elif action in ["SELL_PARTIAL", "SELL_ALL"]:
                proceeds = signal.get("proceeds", 0)
                if proceeds > 0:
                    cash += proceeds
                    trades_total += 1
                    if signal.get("is_win", False):
                        trades_won += 1

        # 3. 盘后状态更新 (严格保证在 1m 撮合全部结束后进行)
        executor.on_day_end()           # 释放 T+1 冻结仓位，重置日内防抖锁
        
        evaluator.evaluate(T_day)       # 更新系统宏观判定，供下一个 T_day 的内层循环读取

        # 日终资产核算
        pos_info = executor._get_position_info()
        T_day_close_price = df_1d.loc[T_day, 'close']
        total_asset = cash + (pos_info["available_shares"] + pos_info["locked_shares"]) * T_day_close_price
        daily_assets.append({
            'date': T_day,
            'total_asset': total_asset,
            'close_price': T_day_close_price
        })

    df_assets = pd.DataFrame(daily_assets)
    if df_assets.empty:
        return {}
        
    df_assets.set_index('date', inplace=True)
    final_capital = df_assets.iloc[-1]['total_asset']
    cum_return = (final_capital - initial_cash) / initial_cash
    
    df_assets['max_asset'] = df_assets['total_asset'].cummax()
    df_assets['drawdown'] = (df_assets['max_asset'] - df_assets['total_asset']) / df_assets['max_asset']
    max_drawdown = df_assets['drawdown'].max()
    
    win_rate = (trades_won / trades_total) if trades_total > 0 else 0.0
    
    return {
        "Ticker": ticker,
        "Initial_Cash": initial_cash,
        "Final_Cash": final_capital,
        "Cum_Return": cum_return,
        "Max_Drawdown": max_drawdown,
        "Total_Trades": trades_total,
        "Win_Rate": win_rate
    }

if __name__ == "__main__":
    init_backtest_db()
    
    # 临时注释掉以防止东方财富 API 超时阻断回测
    # data_engine.full_update(300)
    
    target_pool = ["159995.SZ", "159558.SZ", "515880.SH"]
    results = []
    
    for tk in target_pool:
        dates, df_1d = warmup_and_load_data(tk)
        if not df_1d.empty:
            res = run_single_backtest(tk, dates, df_1d)
            if res:
                results.append(res)
                
    table_lines = [
        "| Ticker      | Initial Cash | Final Cash | Cum Return | Max Drawdown | Trades | Win Rate |",
        "|-------------|--------------|------------|------------|--------------|--------|----------|"
    ]
    for r in results:
        table_lines.append(f"| {r['Ticker']:<11} | {r['Initial_Cash']:>12.2f} | {r['Final_Cash']:>10.2f} | {r['Cum_Return']:>9.2%} | {r['Max_Drawdown']:>12.2%} | {r['Total_Trades']:>6} | {r['Win_Rate']:>8.2%} |")
    table_str = "\n".join(table_lines)
    
    print("\n" + "=" * 60)
    print("【多标的批量回测对比报告(1m极值 T+1隔离)】")
    print("=" * 60)
    print(table_str)
    print("=" * 60 + "\n")
    
    from datetime import datetime
    now = datetime.now()
    timestamp = now.strftime("%Y%m%d%H%M%S")
    report_filename = f"backtest_report_{timestamp}.md"
    report_path = os.path.join(PROJECT_DIR, report_filename)
    
    with open(report_path, "w", encoding="utf-8") as f:
        f.write("# 回测对比报告\n\n")
        f.write(f"**回测执行时间**: {now.strftime('%Y-%m-%d %H:%M:%S')}\n\n")
        f.write(f"**标的池配置**: `{', '.join(target_pool)}`\n\n")
        f.write("## 回测结果\n\n")
        f.write(table_str + "\n")
        
    logger.info(f"报告已保存至 {report_path}")
