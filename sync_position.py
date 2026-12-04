import os
import time
import sys
import datetime
import logging
from typing import Optional, List, Dict, Any
from xtquant.xttrader import XtQuantTrader
from xtquant import xttype
from db_core import get_db_connection

# 配置日志
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(name)s - %(levelname)s - %(message)s')
logger = logging.getLogger("SyncPosition")

def check_time_lock() -> None:
    """强制时间锁：阻止在盘中及结算过渡期干扰本地缓存"""
    now = datetime.datetime.now().time()
    start_time = datetime.time(9, 0, 0)
    end_time = datetime.time(15, 35, 0)
    
    if start_time <= now <= end_time:
        logger.critical("当前处于盘中及结算前 (09:00 - 15:35)，强制约束触发！为避开券商份额结算期，拒绝执行持仓同步。")
        sys.exit(1)

def sync_positions() -> None:
    # 1. 执行强制时间校验
    check_time_lock()
    
    path: str = os.getenv("QMT_USERDATA_PATH", "./userdata_mini")
    session_id: int = int(time.time())
    xt_trader = XtQuantTrader(path, session_id)
    
    account_id: str = os.getenv("QMT_ACCOUNT_ID", "YOUR_ACCOUNT_ID")
    acc = xttype.StockAccount(account_id)
    
    logger.info("正在启动 MiniQMT 交易终端环境...")
    xt_trader.start()
    
    # 2. QMT 客户端连接超时与重试配置
    max_retries: int = 3
    connected: bool = False
    for attempt in range(1, max_retries + 1):
        logger.info(f"正在尝试连接柜台... (第 {attempt}/{max_retries} 次)")
        connect_result = xt_trader.connect()
        if connect_result == 0:
            connected = True
            break
        logger.warning(f"连接失败，错误码: {connect_result}，等待 3 秒后重试...")
        time.sleep(3)
        
    if not connected:
        logger.error("重试 3 次后仍无法连接 MiniQMT 柜台，退出同步任务。")
        return
        
    subscribe_result = xt_trader.subscribe(acc)
    if subscribe_result != 0:
        logger.error(f"订阅账号失败, 错误码: {subscribe_result}")
        return
        
    logger.info("连接成功！正在从券商柜台拉取真实持仓数据...")
    
    # 3. 防抖拉取真实持仓 (防御网络波动导致的返回空列表)
    positions: Optional[List[Any]] = None
    for attempt in range(1, max_retries + 1):
        positions = xt_trader.query_stock_positions(acc)
        if positions is not None:
            break
        logger.warning(f"拉取持仓失败或返回 None，正在重试... (第 {attempt}/{max_retries} 次)")
        time.sleep(3)
        
    if positions is None:
        logger.error("连续 3 次拉取持仓均返回空数据，为防止误触发清零同步，已强行终止！")
        return
        
    real_pos_dict: Dict[str, Dict[str, float]] = {}
    for p in positions:
        real_pos_dict[p.stock_code] = {
            "volume": float(p.volume),
            "can_use_volume": float(p.can_use_volume),
            "open_price": float(p.open_price),
            "market_value": float(p.market_value)
        }
        
    logger.info(f"成功拉取到 {len(real_pos_dict)} 条持仓记录，开始校准本地账本...")
    
    now_str: str = datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    
    with get_db_connection() as conn:
        cursor = conn.cursor()
        cursor.execute("SELECT ticker, available_shares, locked_shares, avg_cost FROM position_manager")
        local_records = cursor.fetchall()
        
        for record in local_records:
            tk, local_avail, local_locked, local_cost = record
            
            if tk in real_pos_dict:
                real_data = real_pos_dict[tk]
                real_avail = real_data["can_use_volume"]
                real_locked = real_data["volume"] - real_data["can_use_volume"]
                real_cost = real_data["open_price"]
                
                # 4. 异常成本隔离 (Cost Ring-fence)
                update_cost: float = real_cost
                cost_warning: bool = False
                
                if local_cost > 0 and real_cost < local_cost * 0.7:
                    logger.warning(f"[{tk}] 检测到重大除权/折算！(券商成本 {real_cost:.3f} < 本地成本 {local_cost:.3f} * 0.7)")
                    logger.warning(f"[{tk}] 触发成本隔离保护：保留本地原始成本线，需人工介入核准 PnL。")
                    update_cost = local_cost
                    cost_warning = True
                
                if local_avail != real_avail or local_locked != real_locked or abs(local_cost - update_cost) > 0.001 or cost_warning:
                    logger.info(f"[{tk}] 发现账本差异，正在执行覆盖：")
                    logger.info(f"  -> 本地记录: 可用={local_avail}, 锁定={local_locked}, 成本={local_cost:.3f}")
                    logger.info(f"  -> 券商真实: 可用={real_avail}, 锁定={real_locked}, 柜台成本={real_cost:.3f} (入账成本={update_cost:.3f})")
                    
                    cursor.execute('''
                        UPDATE position_manager
                        SET available_shares = ?, locked_shares = ?, avg_cost = ?, last_update_time = ?
                        WHERE ticker = ?
                    ''', (real_avail, real_locked, update_cost, now_str, tk))
                    logger.info(f"[{tk}] 同步完成 ✅")
                else:
                    logger.info(f"[{tk}] 数据一致，无需同步。")
            else:
                # 本地有，但柜台没有，执行强平对齐
                if local_avail > 0 or local_locked > 0:
                    logger.warning(f"[{tk}] 柜台已无此标的持仓，但本地账本仍有残留！执行强平清零同步...")
                    cursor.execute('''
                        UPDATE position_manager
                        SET available_shares = 0, locked_shares = 0, last_update_time = ?
                        WHERE ticker = ?
                    ''', (now_str, tk))
                    logger.info(f"[{tk}] 清零同步完成 ✅")
                    
        conn.commit()
    logger.info("所有标的持仓校准完毕！量化引擎已恢复健康。")

if __name__ == "__main__":
    sync_positions()
