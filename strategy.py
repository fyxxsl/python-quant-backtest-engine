import os
import logging
import pandas as pd
from functools import lru_cache
from db_core import get_duckdb_sqlite_conn, DB_PATH
from xtquant import xtdata
logger = logging.getLogger("Strategy")
IS_BACKTEST = False

# ==========================================
# 全局时序基建 (防重复网络 IO)
# ==========================================
@lru_cache(maxsize=1)
def get_cached_calendar() -> pd.DataFrame:
    """全局缓存新浪交易日历，每天仅发起一次 HTTP 请求"""
    import akshare as ak
    trade_cal = ak.tool_trade_date_hist_sina()
    trade_cal['trade_date'] = pd.to_datetime(trade_cal['trade_date']).dt.strftime("%Y%m%d")
    return trade_cal

# ==========================================
# 因子计算引擎
# ==========================================
def evaluate_factor_a(target_date: str) -> tuple[bool, str]:
    if not os.path.exists(DB_PATH):
        return False, "数据库文件不存在"
        
    with get_duckdb_sqlite_conn(DB_PATH) as conn:
        # 优化点 1: 弃用 .pl().to_pandas()，直接使用 DuckDB 原生 .df() 零拷贝到 Pandas
        # 优化点 2: 剔除 SELECT *，仅拉取必需字段
        df = conn.execute(
            "SELECT date, liquidity_share FROM sqlite_db.market_data WHERE ticker=? AND date <= ? ORDER BY date", 
            ['TMT_INDEX', target_date]
        ).df()
    if df.empty or 'liquidity_share' not in df.columns:
        return False, "缺失TMT_INDEX数据或liquidity_share字段"
        
    df['date'] = df['date'].astype(str)
    df = df.dropna(subset=['liquidity_share']).copy()
    
    tmt_ticker = "000998.SH"
    market_tickers = ["000001.SH", "399001.SZ"]
    data_dict = xtdata.get_market_data_ex(
        field_list=["close", "high", "low", "amount"], 
        stock_list=[tmt_ticker] + market_tickers, 
        period="1d", 
        count=60,
        end_time=target_date,
        dividend_type='back'
    )
    if tmt_ticker in data_dict and not data_dict[tmt_ticker].empty:
        df_index = data_dict[tmt_ticker].copy()
        df_index.index = df_index.index.astype(str)
        df_index['index_drop_pct'] = df_index['close'].pct_change()
        
        denom = df_index['high'] - df_index['low']
        denom = denom.replace(0, float('nan'))
        df_index['tmt_close_position'] = ((df_index['close'] - df_index['low']) / denom).fillna(0.5)
        
        df_index['date'] = df_index.index
        df = pd.merge(df, df_index[['date', 'index_drop_pct', 'tmt_close_position']], on='date', how='left')
    else:
        df['index_drop_pct'] = 0.0
        df['tmt_close_position'] = 0.5

    if "000001.SH" in data_dict and "399001.SZ" in data_dict:
        sh_df = data_dict["000001.SH"]
        sz_df = data_dict["399001.SZ"]
        df_market = pd.DataFrame({
            'sh_amount': sh_df['amount'] if 'amount' in sh_df else 0,
            'sz_amount': sz_df['amount'] if 'amount' in sz_df else 0
        })
        df_market['total_market_volume'] = df_market['sh_amount'] + df_market['sz_amount']
        df_market.index = df_market.index.astype(str)
        df_market['date'] = df_market.index
        df = pd.merge(df, df_market[['date', 'total_market_volume']], on='date', how='left')
    else:
        df['total_market_volume'] = 0.0

    df['ma_20'] = df['liquidity_share'].rolling(window=20).mean()
    df['total_vol_ma_20'] = df['total_market_volume'].rolling(window=20).mean()
    df = df.dropna(subset=['ma_20', 'total_vol_ma_20'])
    
    # 因子A重构：3个子条件
    c1 = df['liquidity_share'] < 0.20
    c2 = (df['liquidity_share'] > df['ma_20'] * 1.3) & (df['index_drop_pct'] < -0.03)
    c3 = (df['total_market_volume'] > df['total_vol_ma_20'] * 1.0) & (df['tmt_close_position'] < 0.2)
    
    df['is_risk_off'] = c1 | c2 | c3
    
    trade_cal = get_cached_calendar()
    cal_dates = trade_cal[trade_cal['trade_date'] <= target_date].tail(20).copy()
    cal_dates = cal_dates.rename(columns={'trade_date': 'date'})
    cal_dates['date'] = cal_dates['date'].astype(str)
    
    merged_df = pd.merge(cal_dates, df, on='date', how='left')
    if merged_df.tail(1)['is_risk_off'].isna().any():
        logger.warning(f"因子A触发拦截, 数据缺失")
        return False, "数据不连续，存在NaN缺失，阻断判定"
        
    last_row = merged_df.iloc[-1]
    is_triggered = bool(last_row['is_risk_off'])
    
    trigger_reasons = []
    if last_row['liquidity_share'] < 0.20:
        trigger_reasons.append(f"条件1-相对冰点(占比{last_row['liquidity_share']:.3f}<0.20)")
    if (last_row['liquidity_share'] > last_row['ma_20'] * 1.3) and (last_row['index_drop_pct'] < -0.03):
        trigger_reasons.append(f"条件2-高位派发(占比{last_row['liquidity_share']:.3f}>MA20*1.3且跌幅{last_row['index_drop_pct']:.2%}<-0.03)")
    if (last_row['total_market_volume'] > last_row['total_vol_ma_20'] * 1.0) and (last_row['tmt_close_position'] < 0.2):
        trigger_reasons.append(f"条件3-放量派发(总额{last_row['total_market_volume']/1e8:.2f}亿>均值且日内位<0.2)")
        
    detail = f"{last_row['date']}(占比{last_row['liquidity_share']:.3f}, MA20={last_row['ma_20']:.3f}, 跌幅={last_row['index_drop_pct']:.2%}, 总量={last_row['total_market_volume']/1e8:.2f}亿, 20日均量={last_row['total_vol_ma_20']/1e8:.2f}亿)"
    
    if is_triggered:
        reason_str = " | ".join(trigger_reasons)
        logger.info(f"[{last_row['date']}] 因子A子条件触发: {reason_str}")
        return True, f"TMT_INDEX触发风险: {reason_str} | {detail}"
        
    return False, f"未触发因子A极值: {detail}"


def evaluate_factor_b(target_date: str) -> tuple[bool, str]:

    tickers = ["000688.SH", "399006.SZ"]
    
    # 强制斩断内部 download_history_data2 逻辑。实盘数据已由盘前任务确保缓存到位。
    data_dict = xtdata.get_market_data_ex(
        field_list=["close"], 
        stock_list=tickers, 
        period="1d", 
        count=60,
        end_time=target_date,
        dividend_type='back'
    )
    series_dict = {code: data_dict[code]["close"] for code in tickers if code in data_dict and not data_dict[code].empty}
    if len(series_dict) != len(tickers):
        return False, "行情数据缺失"
        
    df_close = pd.DataFrame(series_dict)
    df_close.index = df_close.index.astype(str)
    
    trade_cal = get_cached_calendar()
    cal_dates = trade_cal[trade_cal['trade_date'] <= target_date].tail(60).copy().set_index('trade_date')
    
    df_close = cal_dates.join(df_close, how='left')
    if len(df_close) < 20:
        return False, "数据点不足20天"
        
    ma20 = df_close.rolling(window=20).mean()
    ma5 = df_close.rolling(window=5).mean()
    
    if df_close.isna().values.any():
        return False, "基础收盘价含 NaN"
        
    last_close = df_close.iloc[-1]
    last_ma20 = ma20.iloc[-1]
    last_ma5 = ma5.iloc[-1]
    date = df_close.index[-1]
    
    bias20 = (df_close - ma20) / ma20
    last_bias20 = bias20.iloc[-1]
    star50_bias20 = last_bias20["000688.SH"]
    chinext_bias20 = last_bias20["399006.SZ"]
    
    if star50_bias20 < -0.12 or chinext_bias20 < -0.12:
        return False, f"[{date}] 触发超跌豁免(STAR50_BIAS20={star50_bias20:.2%}, ChiNext_BIAS20={chinext_bias20:.2%})"
    
    both_broken_ma20 = (last_close["000688.SH"] < last_ma20["000688.SH"]) and (last_close["399006.SZ"] < last_ma20["399006.SZ"])
    any_dead_cross = (last_ma5["000688.SH"] < last_ma20["000688.SH"]) or (last_ma5["399006.SZ"] < last_ma20["399006.SZ"])
    
    is_triggered = bool(both_broken_ma20 and any_dead_cross)
    
    details = []
    for ticker in tickers:
        details.append(f"{ticker}: 收盘价{last_close[ticker]:.2f}(MA20:{last_ma20[ticker]:.2f}, MA5:{last_ma5[ticker]:.2f})")
    
    msg = f"[{date}] " + " | ".join(details)
    
    return is_triggered, f"破位判定: {is_triggered}, {msg}"


def evaluate_factor_c(target_date: str) -> tuple[bool, str]:
    if not os.path.exists(DB_PATH):
        return False, "数据库文件不存在"
        
    with get_duckdb_sqlite_conn(DB_PATH) as conn:
        # 重构回 DuckDB OLAP 引擎，使用参数化绑定消除 f-string 注入，按需提取列
        df = conn.execute(
            "SELECT date, ticker, margin_balance FROM sqlite_db.market_data WHERE date <= ?", 
            [target_date]
        ).df()
        
    if df.empty:
        return False, "缺失margin_balance数据"
        
    tickers = ["159995", "159558", "515880"]
    etf_df = df[df['ticker'].isin(tickers)].copy()
    
    valid_dates = etf_df.groupby('date').size()
    valid_dates = valid_dates[valid_dates == len(tickers)].index
    etf_df = etf_df[etf_df['date'].isin(valid_dates)]
    
    daily_sum = etf_df.groupby('date')['margin_balance'].sum().reset_index().sort_values('date')
    daily_sum['ma_5'] = daily_sum['margin_balance'].rolling(window=5).mean()
    daily_sum = daily_sum.dropna(subset=['ma_5']).copy()
    
    if len(daily_sum) < 3:
        return False, "连续数据不足"
        
    last_2_diffs = daily_sum['ma_5'].diff().tail(2)
    
    # 核心判断逻辑：连续两日 MA5 Diff 均小于 0
    is_triggered = bool((last_2_diffs < 0).all())
    
    dates = daily_sum['date'].tail(2).tolist()
    diffs = last_2_diffs.tolist()
    
    if len(dates) == 2:
         msg = f"连续两日总融资余额MA5净流出判定: {is_triggered}, [{dates[0]}] Diff: {diffs[0]:.2f}, [{dates[1]}] Diff: {diffs[1]:.2f}"
    else:
         msg = f"连续两日总融资余额MA5净流出判定: {is_triggered}"
         
    return is_triggered, f"因子C[{msg}]"


if __name__ == "__main__":
    from datetime import datetime
    
    # 1. 获取当前自然日
    today_str = datetime.now().strftime("%Y%m%d")
    
    # 2. 从全局缓存日历中，筛选严格小于今天的最后一个有效交易日 (T-1)
    trade_cal = get_cached_calendar()
    t_minus_1_date = trade_cal[trade_cal['trade_date'] < today_str]['trade_date'].iloc[-1]
    
    print(f"[测试基准校准] 当前自然日: {today_str} -> T-1 交易日锚定: {t_minus_1_date}")
    
    # 3. 注入 T-1 交易日进行求值
    res_a, reason_a = evaluate_factor_a(t_minus_1_date)
    res_b, reason_b = evaluate_factor_b(t_minus_1_date)
    res_c, reason_c = evaluate_factor_c(t_minus_1_date)
    
    print(f"Factor A: {res_a} | {reason_a}")
    print(f"Factor B: {res_b} | {reason_b}")
    print(f"Factor C: {res_c} | {reason_c}")
    
    trigger_count = sum([res_a, res_b, res_c])
    is_risk_off = trigger_count >= 2
    
    print("\n" + "=" * 40)
    print(f"触发因子数量: {trigger_count} / 3")
    print(f"Regime Evaluation Result -> RISK OFF: {is_risk_off}")
    print("=" * 40)