# strategy/daily_picks.py
# 每日多策略选股：支持单日或时间范围
# 所有数据库查询改用 execute_query，避开 data_from_mysql_to_dataframe 的潜在问题
import pandas as pd
import logging
from CommonProperties import Mysql_Utils
import CommonProperties.Base_Properties as base_properties
from CommonProperties.DateUtility import DateUtility
from CommonProperties.Base_utils import timing_decorator, script_run

logger = logging.getLogger(__name__)


class DailyPicksGenerator:
    """每日选股器：多策略并行，支持时间范围"""

    def __init__(self):
        self.user = base_properties.origin_mysql_user
        self.password = base_properties.origin_mysql_password
        self.host = base_properties.origin_mysql_host
        self.database = base_properties.origin_mysql_database
        self.top_n = 50

    @staticmethod
    def _fmt_date(ymd):
        """
        统一日期格式：YYYYMMDD -> YYYY-MM-DD
        MySQL DATE 类型字段查询用，避免依赖隐式类型转换
        """
        if isinstance(ymd, str) and len(ymd) == 8 and ymd.isdigit():
            return pd.to_datetime(ymd, format='%Y%m%d').strftime('%Y-%m-%d')
        return ymd

    def get_production_weights_version(self):
        """从配置表取当前生产权重版本"""
        df = Mysql_Utils.execute_query(
            user=self.user, password=self.password, host=self.host, database=self.database,
            sql="SELECT weights_version FROM mart_composite_weights WHERE is_production = 1 LIMIT 1"
        )
        if df.empty:
            raise ValueError("mart_composite_weights 中没有标记 is_production=1 的版本")
        return df.iloc[0]['weights_version']

    @timing_decorator
    def load_scores(self, ymd, strategy):
        """按策略加载某日得分"""
        ymd_fmt = self._fmt_date(ymd)

        if strategy == 'composite':
            weights_version = self.get_production_weights_version()
            df = Mysql_Utils.execute_query(
                user=self.user, password=self.password, host=self.host, database=self.database,
                sql=f"""SELECT ymd, stock_code, composite_score, signal_level, weights_version 
                        FROM mart_composite_daily 
                        WHERE ymd='{ymd_fmt}' AND weights_version='{weights_version}'"""
            )
            df['score'] = df['composite_score']
            df['weights_version_out'] = weights_version
        else:
            score_col = f"{strategy}_score"
            df = Mysql_Utils.execute_query(
                user=self.user, password=self.password, host=self.host, database=self.database,
                sql=f"SELECT ymd, stock_code, stock_name, {score_col} FROM dwd_factor_summary WHERE ymd='{ymd_fmt}'"
            )
            df['score'] = df[score_col]
            df['weights_version_out'] = None
            df['signal_level'] = None

        return df

    @timing_decorator
    def load_blacklist(self, ymd):
        """黑名单：只过滤 ST股 和退市股"""
        ymd_fmt = self._fmt_date(ymd)

        # ST股 + 退市股
        st_df = Mysql_Utils.execute_query(
            user=self.user, password=self.password, host=self.host, database=self.database,
            sql=f"SELECT stock_code FROM dwd_ashare_stock_base_info WHERE ymd='{ymd_fmt}' AND (stock_name LIKE '%ST%' OR stock_name LIKE '%退%')"
        )
        blacklist = set(st_df['stock_code'].tolist()) if not st_df.empty else set()

        logger.info(f"{ymd} 黑名单(ST/退市): {len(blacklist)} 只")
        return blacklist

    @timing_decorator
    def generate_picks(self, ymd, strategy='composite', top_n=50, min_signals=10):
        """生成某日某策略的选股"""
        ymd_fmt = self._fmt_date(ymd)

        df = self.load_scores(ymd, strategy)
        if df.empty:
            logger.warning(f"{ymd} [{strategy}] 无数据")
            return pd.DataFrame()

        # 排名
        df['rank_no'] = df['score'].rank(ascending=False, method='min').astype(int)
        df = df.sort_values('rank_no')

        # 黑名单过滤
        blacklist = self.load_blacklist(ymd)
        df = df[~df['stock_code'].isin(blacklist)]

        # 策略特定过滤
        if strategy == 'shrink_down':
            valid = df[df['score'] > 0]
            if len(valid) < min_signals:
                logger.info(f"{ymd} [{strategy}] 有效信号仅 {len(valid)} 只 (<{min_signals})，返回空")
                return pd.DataFrame()
            picks = valid.head(top_n).copy()
        else:
            picks = df.head(top_n).copy()

        # 补充股票名称（composite 策略从码表补）
        if 'stock_name' not in picks.columns or picks['stock_name'].isna().all():
            names = Mysql_Utils.execute_query(
                user=self.user, password=self.password, host=self.host, database=self.database,
                sql=f"SELECT stock_code, stock_name FROM ods_stock_code_daily_insight WHERE ymd='{ymd_fmt}'"
            )
            if not names.empty:
                name_map = dict(zip(names['stock_code'], names['stock_name']))
                picks['stock_name'] = picks['stock_code'].map(name_map)

        # 整理输出
        picks['strategy'] = strategy
        picks['composite_score'] = picks['score']
        picks['is_valid'] = 1
        picks['remark'] = None

        out = picks[['ymd', 'stock_code', 'stock_name', 'strategy', 'rank_no',
                     'composite_score', 'signal_level', 'weights_version_out',
                     'is_valid', 'remark']].copy()
        out = out.rename(columns={'weights_version_out': 'weights_version'})
        out['ymd'] = pd.to_datetime(out['ymd']).dt.strftime('%Y-%m-%d')

        # 落库
        Mysql_Utils.data_from_dataframe_to_mysql(
            user=self.user, password=self.password, host=self.host, database=self.database,
            df=out, table_name='mart_daily_picks',
            merge_on=['ymd', 'stock_code', 'strategy']
        )
        logger.info(f"{ymd} [{strategy}] 选出 {len(picks)} 只，Top1: {picks.iloc[0]['stock_code']} 得分 {picks.iloc[0]['score']:.1f}")
        return picks

    def get_trading_days_list(self, start_date, end_date):
        """获取交易日列表"""
        start_fmt = self._fmt_date(start_date)
        end_fmt = self._fmt_date(end_date)

        df = Mysql_Utils.execute_query(
            user=self.user, password=self.password, host=self.host, database=self.database,
            sql=f"SELECT ymd FROM ods_trading_days_insight WHERE ymd >= '{start_fmt}' AND ymd <= '{end_fmt}'"
        )
        if df.empty:
            return []
        return sorted([d.strftime('%Y%m%d') for d in df['ymd'].unique()])

    @timing_decorator
    def run_range(self, start_date=None, end_date=None, strategies=None):
        """
        跑时间范围内的每日选股

        参数：
            start_date: 开始日期（YYYYMMDD），默认最近5天
            end_date: 结束日期（YYYYMMDD），默认今天
            strategies: 策略列表，默认 ['composite', 'shrink_down', 'chip_low_position']
        """
        if end_date is None:
            end_date = DateUtility.today()
        if start_date is None:
            start_date = DateUtility.next_day(-5)

        if strategies is None:
            strategies = ['composite', 'shrink_down', 'chip_low_position']

        trading_days = self.get_trading_days_list(start_date, end_date)
        if not trading_days:
            logger.error(f"无交易日: {start_date}~{end_date}")
            return

        logger.info(f"开始跑选股: {start_date} ~ {end_date}，共 {len(trading_days)} 个交易日，策略: {strategies}")

        for ymd in trading_days:
            for strategy in strategies:
                try:
                    self.generate_picks(ymd, strategy=strategy)
                except Exception as e:
                    logger.error(f"{ymd} [{strategy}] 选股失败: {e}")

        logger.info(f"选股完成: {start_date} ~ {end_date}")

    @script_run(script_name="daily_picks.py")
    def run(self, start_date=None, end_date=None, strategies=None):
        """
        入口函数：支持单日或时间范围

        用法：
            run()                           # 最近5天
            run(start_date='20261101')      # 从11月1日到今天
            run(start_date='20261101', end_date='20261130')  # 11月整月
            run(strategies=['composite'])   # 只跑composite策略
        """
        self.run_range(start_date, end_date, strategies)


if __name__ == '__main__':
    from CommonProperties import set_config
    set_config.setup_logging_config()

    generator = DailyPicksGenerator()

    # 默认：最近5天
    # generator.run()

    # 或指定范围：
    generator.run(start_date='20261101', end_date='20261130')
    # generator.run(start_date='20261126', strategies=['shrink_down'])
