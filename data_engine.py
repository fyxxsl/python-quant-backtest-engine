import pandas as pd
from db_core import get_db_connection, DB_PATH
import akshare as ak
from tenacity import retry, stop_after_attempt, wait_fixed
import logging
import os
import time
from datetime import datetime, timedelta
import ssl
import urllib3
import socket

# ==========================================
# 0. 强制代理绕过与 SSL/Timeout 降级
# ==========================================
os.environ['NO_PROXY'] = 'eastmoney.com,127.net,sse.com.cn,szse.cn,sina.com.cn'
ssl._create_default_https_context = ssl._create_unverified_context
urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)
socket.setdefaulttimeout(10)

# ==========================================
# 1. 基础配置与日志
# ==========================================
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

# ==========================================
# 2. 数据库初始化
# ==========================================
def init_db():
    logger.info(f"Initializing SQLite database at {DB_PATH}")
    with get_db_connection() as conn:
        cursor = conn.cursor()
        cursor.execute('''
            CREATE TABLE IF NOT EXISTS market_data (
                date TEXT,
                ticker TEXT,
                turnover_ratio REAL,
                liquidity_share REAL,
                margin_balance REAL,
                PRIMARY KEY (date, ticker)
            )
        ''')
        conn.commit()

# ==========================================
# 3. 纯本地缓存校验屏障 (Data Pump 拦截器)
# ==========================================
def verify_qmt_cache(start_date_str: str, end_date_str: str = "") -> None:
    """
    纯本地缓存校验屏障。
    严禁发起网络下载，仅校验盘前外部 Data Pump 落盘的数据是否完整。
    """
    from xtquant import xtdata
    logger.info(f"验证 QMT 本地缓存完整性: {start_date_str} -> {end_date_str if end_date_str else 'Latest'}")
    
    target_pool = [
        "159995.SZ", "159558.SZ", "515880.SH",  # Micro Engine
        "000998.SH", "000688.SH", "399006.SZ",  # Macro Engine (因子B)
        "000001.SH", "399001.SZ"                # Macro Engine (因子A: 流动性分母)
    ]
    
    # 仅读取本地，不触发底层 C++ 的下载器
    data_dict = xtdata.get_market_data_ex(
        field_list=["amount", "close"], 
        stock_list=target_pool, 
        period="1d", 
        start_time=start_date_str,
        end_time=end_date_str
    )
    
    for tk in target_pool:
        if tk not in data_dict or data_dict[tk].empty:
            raise ValueError(f"严重缺失: [{tk}] QMT 本地缓存为空！外部预下载程序可能未执行或数据受损。")
            
    logger.info("所有标的 QMT 预下载缓存校验通过。")

# ==========================================
# 4. 严格数据计算与外部抓取方法 (带 Retry)
# ==========================================
@retry(stop=stop_after_attempt(3), wait=wait_fixed(2))
def fetch_index_amount(symbol: str, date_str: str) -> float:
    """获取特定日期(YYYYMMDD)的某指数单日总成交额(单位: 万元)，从 QMT 缓存读取"""
    from xtquant import xtdata
    
    if symbol.startswith('0'):
        xt_symbol = f"{symbol}.SH"
    elif symbol.startswith('3'):
        xt_symbol = f"{symbol}.SZ"
    else:
        xt_symbol = f"{symbol}.SH"
        
    try:
        data = xtdata.get_market_data_ex(
            field_list=["amount"], 
            stock_list=[xt_symbol], 
            period="1d", 
            count=10, 
            end_time=date_str
        )
        
        if xt_symbol in data and not data[xt_symbol].empty:
            df = data[xt_symbol]
            df.index = df.index.astype(str)
            if date_str in df.index:
                val = float(df.loc[date_str, 'amount']) / 10000.0
                return val
        raise ValueError(f"Date {date_str} not found in fetch_index_amount for {xt_symbol}")
    except Exception as e:
        logger.error(f"提取指数 {xt_symbol} 在 {date_str} 的成交额时发生异常: {e}")
        raise

def update_tmt_liquidity_share(date: str):
    """提取指定日期的缓存数据并计算全市场成交额占比"""
    logger.info(f"--- Updating TMT liquidity share for {date} ---")
    
    try:
        sh_amount = fetch_index_amount("000001", date)
        sz_amount = fetch_index_amount("399001", date)
        tmt_amount = fetch_index_amount("000998", date)
    except Exception as e:
        logger.error(f"[{date}] 获取指数成交额失败，跳过流动性指标更新: {e}")
        return
    
    liquidity_share = None
    total_market = sh_amount + sz_amount
    if total_market > 0:
        liquidity_share = float(tmt_amount / total_market)
        logger.info(f"[{date}] TMT Liquidity Share: {liquidity_share:.4f}")
    else:
        logger.warning(f"[{date}] Missing index market amount. Skipped Liquidity Share calculation.")

    with get_db_connection() as conn:
        cursor = conn.cursor()
        if liquidity_share is not None:
            cursor.execute('''
                INSERT OR IGNORE INTO market_data (date, ticker)
                VALUES (?, ?)
            ''', (date, 'TMT_INDEX'))
            cursor.execute('''
                UPDATE market_data
                SET liquidity_share = ?
                WHERE date = ? AND ticker = ?
            ''', (liquidity_share, date, 'TMT_INDEX'))
        conn.commit()

@retry(stop=stop_after_attempt(3), wait=wait_fixed(2))
def update_margin_balance(date_str: str):
    """
    独立抓取指定日期的两融余额数据（融资余额 margin_balance）。
    """
    target_tickers = ["159995", "159558", "515880"]
    
    try:
        from curl_cffi import requests as c_requests
        url = f'https://query.sse.com.cn/marketdata/tradedata/queryMargin.do?isPagination=false&tabType=mxtype&stockCode=515880&beginDate={date_str}&endDate={date_str}'
        r = c_requests.get(url, impersonate='chrome110', headers={'Referer': 'https://www.sse.com.cn/'}, timeout=10, proxies={"http": None, "https": None})
        data = r.json()
        if data and data.get("result"):
            sh_df = pd.DataFrame(data["result"])
            sh_df.rename(columns={'stockCode': '标的证券代码', 'rzye': '融资余额'}, inplace=True)
        else:
            sh_df = pd.DataFrame()
    except Exception as e:
        logger.warning(f"Failed to fetch SSE margin detail for {date_str} via curl_cffi: {e}")
        raise

    try:
        sz_df = ak.stock_margin_detail_szse(date=date_str)
    except Exception as e:
        logger.warning(f"Failed to fetch SZSE margin detail for {date_str}: {e}")
        raise
        
    if sh_df.empty or sz_df.empty:
        raise ValueError(f"Margin detail data is empty for {date_str}")

    for df in [sh_df, sz_df]:
        code_col = next((c for c in df.columns if '代码' in str(c)), None)
        balance_col = next((c for c in df.columns if '融资余额' in str(c)), None)
        
        if not code_col or not balance_col:
            continue
            
        for ticker in target_tickers:
            match_row = df[df[code_col].astype(str).str.contains(ticker)]
            if not match_row.empty:
                balance = match_row.iloc[0][balance_col]
                if isinstance(balance, str):
                    balance = balance.replace(',', '').strip()
                try:
                    balance_val = float(balance)
                    
                    with get_db_connection() as conn:
                        cursor = conn.cursor()
                        cursor.execute('''
                            INSERT OR IGNORE INTO market_data (date, ticker)
                            VALUES (?, ?)
                        ''', (date_str, ticker))
                        
                        cursor.execute('''
                            UPDATE market_data
                            SET margin_balance = ?
                            WHERE date = ? AND ticker = ?
                        ''', (balance_val, date_str, ticker))
                        conn.commit()
                    logger.info(f"[{date_str}] Upserted margin balance {balance_val} for {ticker}")
                except ValueError:
                    logger.warning(f"[{date_str}] Invalid margin balance value for {ticker}: {balance}")

# ==========================================
# 5. 开放的执行路由
# ==========================================
def full_update(days: int = 45):
    """全量智能更新"""
    logger.info(f"智能更新模式：检查过去 {days} 天的数据缺失...")
    init_db()
    
    today = datetime.now()
    start_date = (today - timedelta(days=days)).strftime("%Y%m%d")
    end_date_str = (today - timedelta(days=1)).strftime("%Y%m%d")
    
    # 强制进行缓存存在性验证 (拉长验证区间至少30天，防止 days=1 刚好卡在非交易日导致误判)
    verify_start = (today - timedelta(days=max(days, 30))).strftime("%Y%m%d")
    verify_qmt_cache(verify_start, end_date_str)
    
    existing_dates = set()
    try:
        with get_db_connection() as conn:
            cursor = conn.cursor()
            cursor.execute("SELECT date FROM market_data GROUP BY date HAVING COUNT(margin_balance) >= 3 AND COUNT(liquidity_share) > 0")
            existing_dates = set(row[0] for row in cursor.fetchall())
    except Exception as e:
        logger.warning(f"获取已有日期失败: {e}")
        
    try:
        trade_dates_df = ak.tool_trade_date_hist_sina()
        trade_dates_df['trade_date'] = pd.to_datetime(trade_dates_df['trade_date']).dt.strftime('%Y%m%d')
        valid_dates = trade_dates_df[
            (trade_dates_df['trade_date'] >= start_date) & 
            (trade_dates_df['trade_date'] <= end_date_str)
        ]['trade_date'].tolist()
    except Exception as e:
        logger.error(f"获取交易日历失败: {e}")
        valid_dates = []

    missing_dates = [d for d in valid_dates if d not in existing_dates]
    
    if not missing_dates:
        logger.info("所有请求的交易日数据均已存在，无需重复计算拉取。")
        return
        
    logger.info(f"发现 {len(missing_dates)} 个缺失的交易日数据，开始基于本地缓存计算与外部接口(两融)拉取...")
    
    for d in missing_dates:
        update_tmt_liquidity_share(d)
        update_margin_balance(d)
        time.sleep(1)

def incremental_update():
    """增量容错更新 (自动回滚 T-5)"""
    init_db()
    today = datetime.now()
    end_date_str = (today - timedelta(days=1)).strftime("%Y%m%d")
    
    max_date = None
    try:
        with get_db_connection() as conn:
            cursor = conn.cursor()
            cursor.execute("SELECT date FROM market_data GROUP BY date HAVING COUNT(margin_balance) >= 3 AND COUNT(liquidity_share) > 0 ORDER BY date DESC LIMIT 1")
            res = cursor.fetchone()
            if res and res[0]:
                max_date = res[0]
    except Exception as e:
        logger.warning(f"Failed to query MAX(date): {e}")

    if max_date:
        max_date_obj = datetime.strptime(max_date, "%Y%m%d")
        start_date_obj = max_date_obj - timedelta(days=5)
        start_date = start_date_obj.strftime("%Y%m%d")
        logger.info(f"增量更新锚点确立：从 {start_date} 开始增量覆盖（已回滚 5 天）。")
        
        verify_qmt_cache(start_date, end_date_str)
        _process_dates(start_date, end_date_str)
    else:
        logger.info("本地数据库无有效记录，自动降级为全量更新。")
        full_update(45)

def _process_dates(start_date: str, end_date: str):
    logger.info(f"Fetching trade dates from {start_date} to {end_date}...")
    try:
        trade_dates_df = ak.tool_trade_date_hist_sina()
        trade_dates_df['trade_date'] = pd.to_datetime(trade_dates_df['trade_date']).dt.strftime('%Y%m%d')
        valid_dates = trade_dates_df[
            (trade_dates_df['trade_date'] >= start_date) & 
            (trade_dates_df['trade_date'] <= end_date)
        ]['trade_date'].tolist()
    except Exception as e:
        logger.error(f"Failed to fetch trade calendar: {e}")
        valid_dates = []

    for d in valid_dates:
        update_tmt_liquidity_share(d)
        update_margin_balance(d)
        time.sleep(1)

def force_backfill_historical_data():
    """T-10 强制残缺清洗与回填"""
    logger.info("=== 开始执行强制回填 historical_data (T-10 到 T-1) ===")
    init_db()
    
    today_str = datetime.now().strftime("%Y%m%d")
    try:
        trade_dates_df = ak.tool_trade_date_hist_sina()
        trade_dates_df['trade_date'] = pd.to_datetime(trade_dates_df['trade_date']).dt.strftime('%Y%m%d')
        past_dates = trade_dates_df[trade_dates_df['trade_date'] < today_str]['trade_date'].tolist()
        target_dates = past_dates[-10:]
    except Exception as e:
        logger.error(f"获取交易日历失败: {e}")
        return
        
    logger.info(f"目标回填日期: {target_dates}")
    
    verify_qmt_cache(target_dates[0], target_dates[-1])
    
    target_tickers = ['159995', '159558', '515880', 'TMT_INDEX']
    
    for d in target_dates:
        logger.info(f"正在强制清理 {d} 的残缺数据...")
        with get_db_connection() as conn:
            cursor = conn.cursor()
            for tk in target_tickers:
                cursor.execute("DELETE FROM market_data WHERE date = ? AND ticker = ?", (d, tk))
            conn.commit()
            
        logger.info(f"重新拉取 {d} 的数据...")
        update_tmt_liquidity_share(d)
        update_margin_balance(d)
        time.sleep(1)
        
    logger.info("=== 强制回填完成 ===")

if __name__ == "__main__":
    # 单独运行脚本时，执行全量重置并拉取 45 天数据
    logger.info("脚本单独运行，进入默认的全量拉取模式...")
    full_update(45)
