# strategy/daily_picks.py
# 每日多策略选股：策略注册表驱动，支持时间范围
import pandas as pd
import logging
from CommonProperties import Mysql_Utils
import CommonProperties.Base_Properties as base_properties
from CommonProperties.DateUtility import DateUtility
from CommonProperties.Base_utils import timing_decorator, script_run

logger = logging.getLogger(__name__)


class DailyPicksGenerator:
    """每日选股器：多策略并行，策略注册表驱动"""

    # ====================================================================
    # 【调节点1】策略注册表：加新策略 = 在这里加一段配置
    # source='composite' → 读 mart_composite_daily（生产权重）
    # source='factor'    → 读 dwd_factor_summary 的 {策略名}_score 列
    # require_positive=True → 只选得分>0的股票（门槛型因子）
    # min_signals → require_positive 时，有效信号不足该值当日空仓
    # ====================================================================
    STRATEGIES = {
        'composite': {
            'source': 'composite',
            'require_positive': False,
            'desc': '多因子加权综合（生产权重），日常主力',
        },
        'shrink_down': {
            'source': 'factor',
            'require_positive': True,
            'min_signals': 10,
            'desc': '缩量+阴线软合成，大跌/恐慌日信号密集',
        },
        'chip_low_position': {
            'source': 'factor',
            'require_positive': False,
            'desc': '现价贴近筹码密集区下沿，低位反弹画像',
        },
        'volume_shrink': {
            'source': 'factor',
            'require_positive': True,
            'min_signals': 30,
            'desc': '纯连续缩量，最稳单因子(ICIR 0.33)',
        },
        'shareholder': {
            'source': 'factor',
            'require_positive': False,
            'desc': '股东数降幅排名，4/8/10月披露季最强',
        },
        'pb': {
            'source': 'factor',
            'require_positive': True,
            'min_signals': 100,
            'desc': '低PB价值，单因子IC最高(0.062)',
        },
    }

    # ====================================================================
    # 【调节点2】每日默认跑哪些策略：日常加减在这里改
    # ====================================================================
    DEFAULT_STRATEGIES = ['composite', 'shrink_down', 'chip_low_position']

    def __init__(self):
        self.user = base_properties.origin_mysql_user
        self.password = base_properties.origin_mysql_password
        self.host = base_properties.origin_mysql_host
        self.database = base_properties.origin_mysql_database
        self.top_n = 50

    @staticmethod
    def _fmt_date(ymd):
        """YYYYMMDD -> YYYY-MM-DD（MySQL DATE 字段查询用）"""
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
        """按策略注册表加载某日得分"""
        ymd_fmt = self._fmt_date(ymd)
        cfg = self.STRATEGIES[strategy]

        if cfg['source'] == 'composite':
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
            if score_col not in df.columns:
                logger.warning(f"{ymd} [{strategy}] dwd_factor_summary 缺少列 {score_col}，跳过")
                return pd.DataFrame()
            df['score'] = df[score_col]
            df['weights_version_out'] = None
            df['signal_level'] = None

        return df

    @timing_decorator
    def load_blacklist(self, ymd):
        """黑名单：只过滤 ST股 和退市股"""
        ymd_fmt = self._fmt_date(ymd)
        st_df = Mysql_Utils.execute_query(
            user=self.user, password=self.password, host=self.host, database=self.database,
            sql=f"SELECT stock_code FROM dwd_ashare_stock_base_info WHERE ymd='{ymd_fmt}' AND (stock_name LIKE '%ST%' OR stock_name LIKE '%退%')"
        )
        blacklist = set(st_df['stock_code'].tolist()) if not st_df.empty else set()
        logger.info(f"{ymd} 黑名单(ST/退市): {len(blacklist)} 只")
        return blacklist

    @timing_decorator
    def generate_picks(self, ymd, strategy='composite', top_n=50, blacklist=None):
        """生成某日某策略的选股"""
        ymd_fmt = self._fmt_date(ymd)
        cfg = self.STRATEGIES[strategy]

        df = self.load_scores(ymd, strategy)
        if df.empty:
            logger.warning(f"{ymd} [{strategy}] 无数据")
            return pd.DataFrame()

        # 排名
        df['rank_no'] = df['score'].rank(ascending=False, method='min').astype(int)
        df = df.sort_values('rank_no')

        # 黑名单过滤（传入则复用，未传入则自查）
        if blacklist is None:
            blacklist = self.load_blacklist(ymd)
        df = df[~df['stock_code'].isin(blacklist)]

        # 门槛型因子：只选得分>0，信号不足当日空仓
        if cfg.get('require_positive'):
            valid = df[df['score'] > 0]
            min_sig = cfg.get('min_signals', 10)
            if len(valid) < min_sig:
                logger.info(f"{ymd} [{strategy}] 有效信号仅 {len(valid)} 只 (<{min_sig})，返回空")
                return pd.DataFrame()
            picks = valid.head(top_n).copy()
        else:
            picks = df.head(top_n).copy()

        if picks.empty:
            logger.info(f"{ymd} [{strategy}] 过滤后无股票可选")
            return pd.DataFrame()

        # 补充股票名称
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

        # 落库（INSERT IGNORE，依赖 uk_ymd_code_strategy）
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
            start_date: YYYYMMDD，默认最近5天
            end_date:   YYYYMMDD，默认今天
            strategies: 策略名列表，默认用 DEFAULT_STRATEGIES（【调节点2】）
        """
        if end_date is None:
            end_date = DateUtility.today()
        if start_date is None:
            start_date = DateUtility.next_day(-5)

        strategies = strategies or self.DEFAULT_STRATEGIES
        unknown = [s for s in strategies if s not in self.STRATEGIES]
        if unknown:
            raise ValueError(f"未知策略: {unknown}，可选: {list(self.STRATEGIES.keys())}")

        trading_days = self.get_trading_days_list(start_date, end_date)
        if not trading_days:
            logger.error(f"无交易日: {start_date}~{end_date}")
            return

        logger.info(f"开始跑选股: {start_date} ~ {end_date}，共 {len(trading_days)} 个交易日，策略: {strategies}")

        for ymd in trading_days:
            blacklist = self.load_blacklist(ymd)  # 黑名单按天查一次，全天策略复用
            for strategy in strategies:
                try:
                    self.generate_picks(ymd, strategy=strategy, blacklist=blacklist)
                except Exception as e:
                    logger.error(f"{ymd} [{strategy}] 选股失败: {e}")

        logger.info(f"选股完成: {start_date} ~ {end_date}")

    @script_run(script_name="daily_picks.py")
    def setup(self, start_date=None, end_date=None, strategies=None):
        """入口函数，参数同 run_range"""
        self.run_range(start_date, end_date, strategies)


if __name__ == '__main__':
    from CommonProperties import set_config
    set_config.setup_logging_config()

    generator = DailyPicksGenerator()

    # ====================================================================
    # 【调节点3】手动跑批：在这里改日期范围和策略
    # ====================================================================
    # generator.setup()                                              # 默认：最近5天 + 默认策略
    generator.setup(start_date='20260101', end_date='20261205')  # 11月整月
    # generator.setup(strategies=['composite', 'pb'])              # 临时换策略组合