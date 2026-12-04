import os
import pandas as pd
import logging
import sys
from datetime import datetime

try:
    from xtquant import xtdata
except ImportError:
    pass

# 把根目录加进 sys.path 以便导入 strategy
sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from quantitative_stock.strategy import evaluate_factor_c, get_cached_calendar

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(name)s - %(levelname)s - %(message)s')
logger = logging.getLogger("WeeklyBacktest")

PROJECT_DIR = os.path.dirname(__file__)
try:
    xtdata.data_dir = os.path.join(PROJECT_DIR, "data")
    xtdata.enable_hello = False
except NameError:
    pass

def run_weekly_backtest(ticker: str, start_date: str, end_date: str):
    logger.info(f"========== 开始周度策略回测: {ticker} ==========")
    
    # 1. 获取日线数据 (为了获取昨日收盘价)
    df_1d_raw = xtdata.get_local_data(["close"], [ticker], period="1d", start_time=start_date, end_time=end_date, dividend_type='back')
    if ticker not in df_1d_raw or df_1d_raw[ticker].empty:
        logger.error(f"未获取到 {ticker} 日线数据。")
        return {}
        
    df_1d = df_1d_raw[ticker].copy()
    df_1d.index = df_1d.index.astype(str)
    df_1d['yesterday_close'] = df_1d['close'].shift(1)
    
    trade_amount = 100000.0  # 每次买入10万
    commission_rate = 0.5 / 10000
    
    holdings = 0
    has_bought_this_week = False
    current_week_num = -1
    
    trades = []
    initial_cash = 100000.0
    current_cash = initial_cash
    
    total_weeks = 0
    current_week_num = -1
    has_bought_this_week = False
    weekly_veto = False
    
    # 遍历每个交易日
    for t_day, row in df_1d.iterrows():
        try:
            date_obj = datetime.strptime(t_day, "%Y%m%d")
        except ValueError:
            continue
            
        weekday = date_obj.weekday() # 0=周一, 3=周四
        week_num = date_obj.isocalendar()[1]
        
        if week_num != current_week_num:
            current_week_num = week_num
            has_bought_this_week = False
            weekly_veto = False
            total_weeks += 1
            
        yesterday_close = row['yesterday_close']
        if pd.isna(yesterday_close):
            continue
            
        # 读取当天的 1分钟数据
        df_1m_raw = xtdata.get_local_data(["close"], [ticker], period="1m", start_time=t_day, end_time=t_day, dividend_type='back')
        if ticker not in df_1m_raw or df_1m_raw[ticker].empty:
            continue
            
        df_1m = df_1m_raw[ticker].copy()
        df_1m.index = df_1m.index.astype(str)
        df_1m = df_1m.loc[df_1m.index.str.startswith(t_day)]
        if df_1m.empty:
            continue
            
        daily_close = row['close']
        
        # 周四：卖出逻辑
        if weekday == 3 and holdings > 0:
            sold = False
            for t_min, min_row in df_1m.iterrows():
                min_time = t_min[-6:] # HHMMSS
                price = min_row['close']
                
                # 10点前如果出现涨幅1% (相对于昨日收盘价)，直接卖出
                if min_time < "100000" and price >= yesterday_close * 1.01:
                    proceeds = holdings * price * (1 - commission_rate)
                    current_cash += proceeds
                    trades.append({"type": "SELL", "date": t_min, "price": price, "shares": holdings, "reason": "早盘冲高1%"})
                    holdings = 0
                    sold = True
                    break
                    
                # 如果到下午2点 (14:00) 还没卖掉，准时卖出
                if min_time >= "140000":
                    proceeds = holdings * price * (1 - commission_rate)
                    current_cash += proceeds
                    trades.append({"type": "SELL", "date": t_min, "price": price, "shares": holdings, "reason": "下午两点定时卖出"})
                    holdings = 0
                    sold = True
                    break
                    
            # 防御性：如果全天数据不全导致没卖掉，在收盘强制卖出
            if holdings > 0:
                price = df_1m.iloc[-1]['close']
                proceeds = holdings * price * (1 - commission_rate)
                current_cash += proceeds
                trades.append({"type": "SELL", "date": t_day + "150000", "price": price, "shares": holdings, "reason": "收盘强制平仓"})
                holdings = 0
                
        # 周一至周三：买入逻辑
        if weekday in [0, 1, 2] and not has_bought_this_week and holdings == 0:
            
            # --- 消除未来函数：获取 T-1 交易日 ---
            trade_cal = get_cached_calendar()
            past_dates = trade_cal[trade_cal['trade_date'] < t_day]['trade_date']
            t_minus_1 = past_dates.iloc[-1] if not past_dates.empty else t_day
            
            # --- 动态状态覆盖机制 (基于 T-1 数据) ---
            is_trap, trap_reason = evaluate_factor_c(t_minus_1)
            if is_trap:
                if "逆势死扛" in trap_reason:
                    if not weekly_veto:
                        logger.warning(f"[{ticker}] {t_day} (T-1={t_minus_1}) 触发死扛，进入周内封禁！")
                    weekly_veto = True
                elif "多杀多踩踏" in trap_reason:
                    if weekly_veto:
                        logger.info(f"[{ticker}] {t_day} (T-1={t_minus_1}) 触发踩踏，解除封禁状态！")
                    else:
                        logger.info(f"[{ticker}] {t_day} (T-1={t_minus_1}) 触发踩踏，维持绿灯，坚决抄底！")
                    weekly_veto = False
                    
            if weekly_veto:
                continue  # 处于封禁状态，跳过今日盯盘
            # -----------------------------------
            
            for t_min, min_row in df_1m.iterrows():
                min_time = t_min[-6:]
                price = min_row['close']
                
                # 10点之前出现跌幅超过1%
                if min_time < "100000" and price <= yesterday_close * 0.99:
                    shares = int(trade_amount / price / 100) * 100
                    if shares > 0:
                        cost = shares * price * (1 + commission_rate)
                        current_cash -= cost
                        holdings = shares
                        has_bought_this_week = True
                        trades.append({"type": "BUY", "date": t_min, "price": price, "shares": shares, "reason": f"早盘跌幅超1% (昨收{yesterday_close:.3f})"})
                    break
                    
    # 统计数据
    total_trades = len([t for t in trades if t['type'] == 'SELL'])
    wins = 0
    
    paired_trades = []
    buy_record = None
    for t in trades:
        if t['type'] == 'BUY':
            buy_record = t
        elif t['type'] == 'SELL' and buy_record is not None:
            pnl = (t['price'] - buy_record['price']) * buy_record['shares']
            pnl_pct = (t['price'] - buy_record['price']) / buy_record['price']
            is_win = pnl > 0
            if is_win:
                wins += 1
            paired_trades.append({
                "Buy_Date": buy_record['date'],
                "Buy_Price": buy_record['price'],
                "Buy_Reason": buy_record['reason'],
                "Sell_Date": t['date'],
                "Sell_Price": t['price'],
                "Sell_Reason": t['reason'],
                "PnL": pnl,
                "PnL_Pct": pnl_pct,
                "Is_Win": is_win
            })
            buy_record = None
            
    win_rate = wins / total_trades if total_trades > 0 else 0.0
    final_asset = current_cash + (holdings * daily_close if holdings > 0 else 0)
    return_rate = (final_asset - initial_cash) / initial_cash
    
    logger.info(f"[{ticker}] 共涉及 {total_weeks} 个自然周，实际开仓次数: {total_trades}")
    logger.info(f"[{ticker}] 胜率: {win_rate:.2%}, 累计收益率: {return_rate:.2%}")
    
    return {
        "Ticker": ticker,
        "Total_Weeks": total_weeks,
        "Total_Trades": total_trades,
        "Win_Rate": win_rate,
        "Return": return_rate,
        "Paired_Trades": paired_trades
    }

if __name__ == "__main__":
    # 今年初至今
    start_date = "20260101"
    end_date = datetime.now().strftime("%Y%m%d")
    
    target_pool = ["159995.SZ", "159558.SZ", "515880.SH"]
    results = []
    
    for tk in target_pool:
        res = run_weekly_backtest(tk, start_date, end_date)
        if res:
            results.append(res)
            
    print("\n============================== 最终周度回测结果 ==============================")
    print(f"{'标的代码':<12} | {'回测周数':<8} | {'交易次数':<8} | {'胜率':<8} | {'收益率':<8}")
    print("-" * 65)
    for res in results:
        print(f"{res['Ticker']:<12} | {res['Total_Weeks']:<12} | {res['Total_Trades']:<12} | {res['Win_Rate']*100:>6.2f}% | {res['Return']*100:>6.2f}%")
    print("==============================================================================")
    
    # 导出详细明细
    all_trades_df = []
    for res in results:
        for pt in res['Paired_Trades']:
            row = {"Ticker": res['Ticker']}
            row.update(pt)
            all_trades_df.append(row)
            
    if all_trades_df:
        df = pd.DataFrame(all_trades_df)
        df.to_csv("trade_details.csv", index=False, encoding='utf-8-sig')
        print("详细交易记录已保存至 trade_details.csv")
