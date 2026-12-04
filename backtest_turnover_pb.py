import os
import sys
import sqlite3
import logging
import datetime
import numpy as np
import pandas as pd
from typing import List, Dict, Any, Optional

# 配置控制台日志
logging.basicConfig(level=logging.INFO, format='%(asctime)s - [%(levelname)s] - %(message)s')
logger = logging.getLogger("TurnoverPBBacktest")

PROJECT_DIR = os.path.dirname(os.path.abspath(__file__))
CACHE_DB_PATH = os.path.join(PROJECT_DIR, "turnover_pb_cache.db")

# ==============================================================================
# 1. 经典推荐股票池配置
# ==============================================================================
RECOMMENDED_STOCK_POOL = {
    "大宗供应链与现代物流": [
        ("sh.600153", "建发股份"),
        ("sh.600704", "物产中大"),
        ("sh.600755", "厦门国贸"),
        ("sh.600057", "厦门象屿"),
    ],
    "消费制造与家电龙头": [
        ("sz.000651", "格力电器"),
        ("sz.000333", "美的集团"),
        ("sh.600690", "海尔智家"),
    ],
    "汽车整车制造龙头": [
        ("sz.000625", "长安汽车"),
        ("sh.600104", "上汽集团"),
    ],
    "医药商业流通龙头": [
        ("sh.601607", "上海医药"),
        ("sz.000028", "国药一致"),
    ],
    "基建与重型工程龙头": [
        ("sh.601668", "中国建筑"),
    ]
}

# 专为 PB 集中在 1.5 ~ 3.0 区间且周转率高精选的白马龙头池
PB_15_30_STOCK_POOL = [
    ("sh.600690", "海尔智家"),  # PB 均值 2.61, 周转率 1.07
    ("sh.600233", "圆通速递"),  # PB 均值 2.60, 周转率 1.40
    ("sz.000651", "格力电器"),  # PB 均值 2.36, 周转率 ~0.9
    ("sh.601058", "赛轮轮胎"),  # PB 均值 2.45, 周转率 0.82
    ("sz.000333", "美的集团"),  # PB 均值 3.37(回调时入场), 周转率 0.82
    ("sz.002572", "索菲亚"),    # PB 均值 3.13, 周转率 0.88
    ("sh.600998", "九州通"),    # PB 均值 1.33(活跃期1.5-2.5), 周转率 1.62
    ("sh.600741", "华域汽车"),  # PB 均值 1.32(活跃期1.5-2.2), 周转率 0.99
]

def get_default_pool() -> List[str]:
    pool = []
    for sector, items in RECOMMENDED_STOCK_POOL.items():
        for code, name in items:
            pool.append(code)
    return pool

def get_pb_15_30_pool() -> List[str]:
    return [code for code, name in PB_15_30_STOCK_POOL]


# ==============================================================================
# 2. 数据获取与缓存引擎 (基于 BaoStock，无未来函数对齐)
# ==============================================================================
class FinancialDataEngine:
    def __init__(self, db_path: str = CACHE_DB_PATH):
        self.db_path = db_path
        self._init_db()

    def _init_db(self):
        with sqlite3.connect(self.db_path) as conn:
            cursor = conn.cursor()
            # 存储日线行情及估值指标 (后复权)
            cursor.execute('''
                CREATE TABLE IF NOT EXISTS daily_kline (
                    date TEXT,
                    code TEXT,
                    open REAL,
                    high REAL,
                    low REAL,
                    close REAL,
                    volume REAL,
                    amount REAL,
                    turn REAL,
                    pbMRQ REAL,
                    peTTM REAL,
                    PRIMARY KEY (date, code)
                )
            ''')
            # 存储季频营运能力财务指标
            cursor.execute('''
                CREATE TABLE IF NOT EXISTS financial_operation (
                    code TEXT,
                    pubDate TEXT,
                    statDate TEXT,
                    AssetTurnRatio REAL,
                    CATurnRatio REAL,
                    PRIMARY KEY (code, pubDate, statDate)
                )
            ''')
            conn.commit()

    def fetch_stock_data(self, code: str, start_date: str = "2016-01-01", end_date: str = "2026-06-30", force_reload: bool = False) -> pd.DataFrame:
        """
        获取单只股票的日线及无未来函数的资本周转率数据
        """
        import baostock as bs
        
        # 1. 检查本地缓存是否存在
        with sqlite3.connect(self.db_path) as conn:
            cursor = conn.cursor()
            cursor.execute("SELECT COUNT(*) FROM daily_kline WHERE code = ? AND date >= ? AND date <= ?", (code, start_date, end_date))
            k_count = cursor.fetchone()[0]
            cursor.execute("SELECT COUNT(*) FROM financial_operation WHERE code = ?", (code,))
            fin_count = cursor.fetchone()[0]

        need_download = force_reload or (k_count < 100) or (fin_count == 0)

        if need_download:
            logger.info(f"[{code}] 本地缓存不足，连接 BaoStock 下载历史日线及财务指标...")
            bs.login()
            try:
                # 抓取日线后复权 K 线 (频率 d, adjustflag=2 代表后复权)
                rs = bs.query_history_k_data_plus(
                    code,
                    "date,code,open,high,low,close,volume,amount,turn,pbMRQ,peTTM",
                    start_date=start_date,
                    end_date=end_date,
                    frequency="d",
                    adjustflag="2"
                )
                k_data = []
                while (rs.error_code == '0') and rs.next():
                    k_data.append(rs.get_row_data())

                if k_data:
                    df_k = pd.DataFrame(k_data, columns=rs.fields)
                    # 清洗数值字段
                    numeric_cols = ['open', 'high', 'low', 'close', 'volume', 'amount', 'turn', 'pbMRQ', 'peTTM']
                    for col in numeric_cols:
                        df_k[col] = pd.to_numeric(df_k[col], errors='coerce')

                    with sqlite3.connect(self.db_path) as conn:
                        df_k.to_sql('daily_kline', conn, if_exists='append', index=False)
                    logger.info(f"[{code}] 成功落盘日线数据 {len(df_k)} 条。")

                # 抓取季频营运能力 (2015-2026 年，包含资产周转率)
                op_data = []
                start_year = int(start_date[:4]) - 1
                end_year = int(end_date[:4])
                for yr in range(start_year, end_year + 1):
                    for q in [1, 2, 3, 4]:
                        rs_op = bs.query_operation_data(code=code, year=yr, quarter=q)
                        while (rs_op.error_code == '0') and rs_op.next():
                            op_data.append(rs_op.get_row_data())

                if op_data:
                    df_op = pd.DataFrame(op_data, columns=rs_op.fields)
                    df_op = df_op[['code', 'pubDate', 'statDate', 'AssetTurnRatio', 'CATurnRatio']].copy()
                    df_op['AssetTurnRatio'] = pd.to_numeric(df_op['AssetTurnRatio'], errors='coerce')
                    df_op['CATurnRatio'] = pd.to_numeric(df_op['CATurnRatio'], errors='coerce')
                    # 剔除空公告日的脏数据
                    df_op = df_op[df_op['pubDate'].str.len() > 0].drop_duplicates(subset=['code', 'pubDate', 'statDate'])

                    with sqlite3.connect(self.db_path) as conn:
                        df_op.to_sql('financial_operation', conn, if_exists='append', index=False)
                    logger.info(f"[{code}] 成功落盘财务营运指标 {len(df_op)} 条。")

            finally:
                bs.logout()

        # 2. 从本地 SQLite 读取完整数据
        with sqlite3.connect(self.db_path) as conn:
            df_daily = pd.read_sql_query(
                "SELECT * FROM daily_kline WHERE code = ? AND date >= ? AND date <= ? ORDER BY date",
                conn,
                params=(code, start_date, end_date)
            )
            df_fin = pd.read_sql_query(
                "SELECT * FROM financial_operation WHERE code = ? ORDER BY pubDate",
                conn,
                params=(code,)
            )

        if df_daily.empty:
            logger.warning(f"[{code}] 未查找到有效日线数据！")
            return pd.DataFrame()

        # 3. 严格无未来函数对齐：计算年化资本周转率 (TTM) 并按 pubDate 公告日生效
        # 季报为累计口径：Q1乘4, Q2乘2, Q3乘4/3, Q4即全年
        def calc_annualized_turnover(row):
            ratio = row['AssetTurnRatio']
            if pd.isna(ratio) or ratio <= 0:
                return np.nan
            stat_date = str(row['statDate'])
            if stat_date.endswith('-03-31'):
                return ratio * 4.0
            elif stat_date.endswith('-06-30'):
                return ratio * 2.0
            elif stat_date.endswith('-09-30'):
                return ratio * (4.0 / 3.0)
            else:
                return ratio

        if not df_fin.empty:
            df_fin['annual_turnover'] = df_fin.apply(calc_annualized_turnover, axis=1)
            # 按 pubDate 取最新的财报
            fin_events = df_fin.dropna(subset=['pubDate', 'annual_turnover']).sort_values('pubDate')
            fin_events = fin_events.drop_duplicates(subset=['pubDate'], keep='last')
            fin_events = fin_events[['pubDate', 'annual_turnover', 'AssetTurnRatio']].rename(columns={'pubDate': 'date'})

            # 合并到日线数据
            df_merged = pd.merge(df_daily, fin_events, on='date', how='left')
            # 核心防未来函数：仅在公告日之后前向填充 (ffill)
            df_merged['annual_turnover'] = df_merged['annual_turnover'].ffill()
            df_merged['raw_turnover'] = df_merged['AssetTurnRatio'].ffill()
        else:
            df_merged = df_daily.copy()
            df_merged['annual_turnover'] = np.nan
            df_merged['raw_turnover'] = np.nan

        df_merged.set_index('date', inplace=True)
        return df_merged

# ==============================================================================
# 3. 策略回测执行引擎 (高点刷新、X%移动止损、双条件选股与30日冷静期)
# ==============================================================================
class TurnoverPBBacktest:
    def __init__(
        self,
        stock_pool: List[str],
        start_date: str = "2016-01-01",
        end_date: str = "2026-06-30",
        a: float = 0.8,              # 资本周转率阈值 (年化周转率 > a)
        b: float = 3.0,              # 市净率上限阈值 (PB <= b)
        pb_min: float = 0.0,         # 市净率下限阈值 (PB >= pb_min)
        x: float = 90.0,             # 卖出条件：跌破买入后历史收盘最高价的 X% (即回撤 100-X%)
        cooling_days: int = 30,      # 冷静期交易日天数
        initial_cash: float = 100000.0,
        commission_rate: float = 0.0003, # 佣金万三
        stamp_tax: float = 0.0005,       # 卖出印花税万五
        use_annualized_turnover: bool = True # 是否采用季度年化周转率
    ):
        self.stock_pool = stock_pool
        self.start_date = start_date
        self.end_date = end_date
        self.a = a
        self.b = b
        self.pb_min = pb_min
        self.x_pct = x / 100.0
        self.cooling_days = cooling_days
        self.initial_cash = initial_cash
        self.commission_rate = commission_rate
        self.stamp_tax = stamp_tax
        self.use_annualized_turnover = use_annualized_turnover
        
        self.data_engine = FinancialDataEngine()
        self.market_data: Dict[str, pd.DataFrame] = {}
        self.all_trade_dates: List[str] = []

    def load_data(self):
        logger.info(f"开始加载股票池历史数据（{len(self.stock_pool)} 只标的，区间: {self.start_date} -> {self.end_date}）...")
        date_set = set()
        for ticker in self.stock_pool:
            df = self.data_engine.fetch_stock_data(ticker, self.start_date, self.end_date)
            if not df.empty:
                self.market_data[ticker] = df
                date_set.update(df.index.tolist())

        self.all_trade_dates = sorted(list(date_set))
        logger.info(f"数据加载就绪，累计覆盖 {len(self.all_trade_dates)} 个有效交易日。")

    def run(self) -> Dict[str, Any]:
        """
        执行逐日历史回测推演
        """
        if not self.all_trade_dates:
            self.load_data()

        cash = self.initial_cash
        # 持仓结构: {ticker: {'shares': int, 'cost': float, 'highest_price': float, 'buy_date': str}}
        positions: Dict[str, Dict[str, Any]] = {}
        # 冷静期结构: {ticker: last_sell_trade_date_index}
        cooling_tracker: Dict[str, int] = {}
        
        trade_logs = []
        daily_records = []

        total_trades = 0
        winning_trades = 0
        total_pnl = 0.0

        for date_idx, cur_date in enumerate(self.all_trade_dates):
            # -------------------------------------------------------------
            # 1. 卖出判定：对所有当前持仓股票，检测是否低于最高价的 X%
            # -------------------------------------------------------------
            stocks_to_sell = []
            for ticker, pos in list(positions.items()):
                df_ticker = self.market_data.get(ticker)
                if df_ticker is None or cur_date not in df_ticker.index:
                    continue

                cur_close = df_ticker.loc[cur_date, 'close']
                highest_price = pos['highest_price']

                # 刷新最高价
                if cur_close > highest_price:
                    highest_price = cur_close
                    pos['highest_price'] = highest_price

                # 触发条件：当前收盘价低于买入后最高价的 X% (例如 90%)
                threshold_price = highest_price * self.x_pct
                if cur_close < threshold_price:
                    stocks_to_sell.append((ticker, cur_close, highest_price))

            # 执行卖出
            for ticker, cur_close, peak_price in stocks_to_sell:
                pos = positions.pop(ticker)
                shares = pos['shares']
                gross_amount = shares * cur_close
                cost_amount = shares * pos['cost']
                commission = gross_amount * self.commission_rate
                tax = gross_amount * self.stamp_tax
                net_proceeds = gross_amount - commission - tax
                
                trade_pnl = net_proceeds - cost_amount
                trade_ret = (cur_close - pos['cost']) / pos['cost']
                
                cash += net_proceeds
                cooling_tracker[ticker] = date_idx  # 记录卖出当日的交易日索引

                total_trades += 1
                if trade_pnl > 0:
                    winning_trades += 1
                total_pnl += trade_pnl

                trade_logs.append({
                    "date": cur_date,
                    "ticker": ticker,
                    "action": "SELL",
                    "price": cur_close,
                    "shares": shares,
                    "pnl": trade_pnl,
                    "return": trade_ret,
                    "peak_price": peak_price,
                    "reason": f"跌破最高价 {peak_price:.2f} 的 {self.x_pct*100:.0f}% (阈值 {peak_price*self.x_pct:.2f})"
                })

            # -------------------------------------------------------------
            # 2. 刷新未被卖出持仓的最高价
            # -------------------------------------------------------------
            for ticker, pos in positions.items():
                df_ticker = self.market_data.get(ticker)
                if df_ticker is not None and cur_date in df_ticker.index:
                    cur_close = df_ticker.loc[cur_date, 'close']
                    if cur_close > pos['highest_price']:
                        pos['highest_price'] = cur_close

            # -------------------------------------------------------------
            # 3. 买入判定：周转率 > a 且 PB < b，排除持仓与30日冷静期标的
            # -------------------------------------------------------------
            candidates = []
            for ticker in self.stock_pool:
                # 排除已经持有的股票
                if ticker in positions:
                    continue

                # 排除冷静期内标的 (距离上次卖出不足 30 个交易日)
                if ticker in cooling_tracker:
                    elapsed_days = date_idx - cooling_tracker[ticker]
                    if elapsed_days <= self.cooling_days:
                        continue

                df_ticker = self.market_data.get(ticker)
                if df_ticker is None or cur_date not in df_ticker.index:
                    continue

                row = df_ticker.loc[cur_date]
                turnover = row['annual_turnover'] if self.use_annualized_turnover else row['raw_turnover']
                pb = row['pbMRQ']

                # 条件过滤：资本周转率 > a 且 市净率 pb_min <= pb <= b
                if pd.notna(turnover) and pd.notna(pb):
                    if (turnover > self.a) and (self.pb_min <= pb <= self.b):
                        candidates.append((ticker, row['close'], turnover, pb))

            # 资金全额均分买入所有达标候选股票
            if candidates and cash > 1000:
                n_targets = len(candidates)
                capital_per_stock = cash / n_targets

                for ticker, cur_close, turnover_val, pb_val in candidates:
                    # 每手 100 股向下取整
                    afford_shares = int(capital_per_stock / (cur_close * (1 + self.commission_rate)))
                    target_shares = (afford_shares // 100) * 100

                    if target_shares >= 100:
                        buy_amount = target_shares * cur_close
                        fee = buy_amount * self.commission_rate
                        total_cost = buy_amount + fee

                        if cash >= total_cost:
                            cash -= total_cost
                            positions[ticker] = {
                                "shares": target_shares,
                                "cost": cur_close,
                                "highest_price": cur_close,
                                "buy_date": cur_date
                            }

                            trade_logs.append({
                                "date": cur_date,
                                "ticker": ticker,
                                "action": "BUY",
                                "price": cur_close,
                                "shares": target_shares,
                                "turnover": turnover_val,
                                "pb": pb_val,
                                "reason": f"周转率 {turnover_val:.2f} > {self.a} 且 PB {pb_val:.2f} ∈ [{self.pb_min}, {self.b}]"
                            })

            # -------------------------------------------------------------
            # 4. 每日资产核算 (盯市结算)
            # -------------------------------------------------------------
            holdings_market_value = 0.0
            for ticker, pos in positions.items():
                df_ticker = self.market_data.get(ticker)
                if df_ticker is not None and cur_date in df_ticker.index:
                    px = df_ticker.loc[cur_date, 'close']
                else:
                    px = pos['cost']
                holdings_market_value += pos['shares'] * px

            total_asset = cash + holdings_market_value
            daily_records.append({
                "date": cur_date,
                "cash": cash,
                "market_value": holdings_market_value,
                "total_asset": total_asset,
                "position_count": len(positions)
            })

        # -------------------------------------------------------------
        # 5. 生成统计指标
        # -------------------------------------------------------------
        df_assets = pd.DataFrame(daily_records)
        df_trades = pd.DataFrame(trade_logs)

        if df_assets.empty:
            return {}

        df_assets.set_index('date', inplace=True)
        final_asset = df_assets.iloc[-1]['total_asset']
        cum_return = (final_asset - self.initial_cash) / self.initial_cash

        # 计算最大回撤
        df_assets['peak'] = df_assets['total_asset'].cummax()
        df_assets['drawdown'] = (df_assets['peak'] - df_assets['total_asset']) / df_assets['peak']
        max_drawdown = df_assets['drawdown'].max()

        # 计算年化复合收益率 (CAGR)
        total_days = len(df_assets)
        years = max(total_days / 244.0, 0.1)
        cagr = (final_asset / self.initial_cash) ** (1.0 / years) - 1.0

        # 计算夏普比率 (日收益率年化，无风险利率按 2% 估算)
        df_assets['daily_ret'] = df_assets['total_asset'].pct_change().fillna(0)
        daily_mean = df_assets['daily_ret'].mean()
        daily_std = df_assets['daily_ret'].std()
        sharpe = ((daily_mean * 244) - 0.02) / (daily_std * np.sqrt(244)) if daily_std > 0 else 0.0

        # 卡玛比率
        calmar = cagr / max_drawdown if max_drawdown > 0 else 0.0

        win_rate = (winning_trades / total_trades) if total_trades > 0 else 0.0

        return {
            "Initial_Cash": self.initial_cash,
            "Final_Asset": final_asset,
            "Cum_Return": cum_return,
            "CAGR": cagr,
            "Max_Drawdown": max_drawdown,
            "Sharpe_Ratio": sharpe,
            "Calmar_Ratio": calmar,
            "Total_Trades": total_trades,
            "Win_Rate": win_rate,
            "Daily_Assets": df_assets,
            "Trades_DF": df_trades
        }

# ==============================================================================
# 4. 主程序入口与回测执行演示
# ==============================================================================
if __name__ == "__main__":
    import argparse
    parser = argparse.ArgumentParser(description="资本周转率与市净率低吸高点追踪回测系统")
    parser.add_argument("--a", type=float, default=0.8, help="资本周转率阈值 a (默认 0.8)")
    parser.add_argument("--b", type=float, default=3.0, help="市净率上限阈值 b (默认 3.0)")
    parser.add_argument("--pb_min", type=float, default=0.0, help="市净率下限阈值 pb_min (默认 0.0)")
    parser.add_argument("--x", type=float, default=90.0, help="卖出阈值 X (低于最高价 X%% 卖出，默认 90.0)")
    parser.add_argument("--cooling", type=int, default=30, help="卖出冷静期天数 (默认 30)")
    parser.add_argument("--pool", type=str, default="default", choices=["default", "mid_pb"], help="股票池: default(12只综合池), mid_pb(8只PB在1.5-3之间的优质高周转白马池)")
    parser.add_argument("--stocks", type=str, default="", help="测试标的代码，逗号分隔，如 sh.600153,sh.600704")
    args = parser.parse_args()

    # 1. 确定回测股票池
    if args.stocks:
        custom_pool = [s.strip() for s in args.stocks.split(",") if s.strip()]
        test_pool = custom_pool
    elif args.pool == "mid_pb":
        test_pool = get_pb_15_30_pool()
    else:
        test_pool = get_default_pool()

    print("=" * 80)
    print("【资本周转率 ＞ a 且 市净率 ∈ [pb_min, b] 全资金均分买入 + 高点追踪回测系统】")
    print("=" * 80)
    print(f"回测区间: 2016-01-01 至 2026-06-30 (10年日线周期)")
    print(f"策略参数配置:")
    print(f"  - 资本周转率下限 (a): {args.a}")
    print(f"  - 市净率过滤区间:     [{args.pb_min}, {args.b}]")
    print(f"  - 移动止损比例 (x):   {args.x}% (即自最高价回撤 {100-args.x:.1f}% 止损/止盈)")
    print(f"  - 卖出冷静期:         {args.cooling} 个交易日")
    print(f"  - 股票池类型:         {args.pool} (规模: {len(test_pool)} 只标的)")
    print("=" * 80)

    # 2. 实例化并运行回测
    engine = TurnoverPBBacktest(
        stock_pool=test_pool,
        start_date="2016-01-01",
        end_date="2026-06-30",
        a=args.a,
        b=args.b,
        pb_min=args.pb_min,
        x=args.x,
        cooling_days=args.cooling,
        initial_cash=100000.0
    )

    result = engine.run()

    if not result:
        print("回测无有效结果，请检查数据。")
        sys.exit(0)

    # 3. 输出控制台性能报告
    print("\n" + "=" * 80)
    print("【回测绩效与风险评估报告】")
    print("=" * 80)
    print(f"初始本金:       {result['Initial_Cash']:>14,.2f} 元")
    print(f"最终总资产:     {result['Final_Asset']:>14,.2f} 元")
    print(f"累计收益率:     {result['Cum_Return']:>14.2%}")
    print(f"年化复合收益率: {result['CAGR']:>14.2%}")
    print(f"最大回撤 (MDD): {result['Max_Drawdown']:>14.2%}")
    print(f"夏普比率:       {result['Sharpe_Ratio']:>14.2f}")
    print(f"卡玛比率:       {result['Calmar_Ratio']:>14.2f}")
    print(f"总交易笔数:     {result['Total_Trades']:>14d} 笔")
    print(f"交易胜率:       {result['Win_Rate']:>14.2%}")
    print("=" * 80)

    # 4. 生成 Markdown 详细报告
    now_str = datetime.datetime.now().strftime("%Y%m%d_%H%M%S")
    report_file = os.path.join(PROJECT_DIR, f"turnover_pb_report_{now_str}.md")
    
    df_trades = result.get("Trades_DF", pd.DataFrame())
    recent_trades_table = ""
    if not df_trades.empty:
        recent_trades = df_trades.tail(20)
        recent_trades_table = recent_trades.to_markdown(index=False)

    report_content = f"""# 资本周转率与市净率选股 + 最高价追踪回测报告

- **回测周期**: 2016-01-01 至 2026-06-30 (10年长周期日线)
- **策略参数**:
  - 资本周转率阈值 $a$: `{args.a}`
  - 市净率过滤区间: `[{args.pb_min}, {args.b}]`
  - 移动止损阈值 $X$: `{args.x}%`（自最高点回撤 `{100-args.x:.1f}%` 止损）
  - 卖出冷静期: `{args.cooling}` 交易日
- **标的池规模**: {len(test_pool)} 只 (`{args.pool}`)

## 核心绩效表现

| 核心指标 | 数值 |
| :--- | :--- |
| **初始资金** | ¥{result['Initial_Cash']:,.2f} |
| **期末总资产** | ¥{result['Final_Asset']:,.2f} |
| **累计收益率** | **{result['Cum_Return']:.2%}** |
| **年化收益率 (CAGR)** | **{result['CAGR']:.2%}** |
| **最大历史回撤** | **{result['Max_Drawdown']:.2%}** |
| **夏普比率 (Sharpe)** | {result['Sharpe_Ratio']:.2f} |
| **卡玛比率 (Calmar)** | {result['Calmar_Ratio']:.2f} |
| **总完成交易次数** | {result['Total_Trades']} 笔 |
| **交易胜率** | {result['Win_Rate']:.2%} |

## 推荐标的池配置
`{', '.join(test_pool)}`

## 最近 20 笔交易明细记录
{recent_trades_table}
"""
    with open(report_file, "w", encoding="utf-8") as f:
        f.write(report_content)
    print(f"\n[OK] 完整回测报告已成功保存至:\n{report_file}\n")
