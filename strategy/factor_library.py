# strategy/factor_library.py
import pandas as pd
import numpy as np
import logging
import math
from CommonProperties import Mysql_Utils
from CommonProperties.DateUtility import DateUtility
from CommonProperties.Base_utils import timing_decorator, script_run
from CommonProperties import set_config
logger = logging.getLogger(__name__)
set_config.setup_logging_config()

class FactorLibrary:
    """因子计算库：改为百分制输出"""

    def __init__(self):
        self.user = Mysql_Utils.origin_user
        self.password = Mysql_Utils.origin_password
        self.host = Mysql_Utils.origin_host
        self.database = Mysql_Utils.origin_database
        # 简单缓存，不强制依赖
        self.cached_factors = {}
        # 获取全量股票列表（stock_code, stock_name）
        self.stocks_df = Mysql_Utils.get_stock_codes_latest()


    def get_trading_days(self, start_date, end_date):
        """获取交易日列表"""
        try:
            trading_days_df = Mysql_Utils.data_from_mysql_to_dataframe(
                user=self.user,
                password=self.password,
                host=self.host,
                database=self.database,
                table_name='ods_trading_days_insight',
                start_date=start_date,
                end_date=end_date,
                cols=['ymd']
            )

            if trading_days_df.empty:
                return []

            # 直接返回排序后的日期列表
            trading_days = sorted(trading_days_df['ymd'].unique())
            return [d.strftime('%Y%m%d') for d in trading_days]

        except Exception as e:
            logger.error(f"获取交易日失败：{str(e)}")
            return []


    @timing_decorator
    def pb_factor_score(self, start_date, end_date, reverse=True, save_to_cache=True):
        """
        计算 PB 因子百分制评分
        source_table: dwd_ashare_stock_base_info
        简化版：对于 pb >0 的股票，根据每日截面计算 pb 排名。
        reverse为 True（默认）, pb升序排名, pb越小, 排名值越小, 打分越高（有效数据得分[1, 100]，无效数据得分0）
        reverse为 False, pb降序排名, pb越大, 排名越小, 打分越高（有效数据得分[1, 100]，无效数据得分0）
        """
        try:
            # 获取PB数据
            pb_df = Mysql_Utils.data_from_mysql_to_dataframe(
                user=self.user,
                password=self.password,
                host=self.host,
                database=self.database,
                table_name='dwd_ashare_stock_base_info',
                start_date=start_date,
                end_date=end_date,
                cols=['ymd', 'stock_code', 'pb']
            )

            if pb_df.empty:
                return pd.DataFrame(columns=['ymd', 'stock_code', 'pb_score'])

            # 转换数值，无效值变为NaN
            pb_df['pb'] = pd.to_numeric(pb_df['pb'], errors='coerce')
            # 新增：pb<=0 视为无效（0 是 dwd 层缺失填充值，负 PB 是净资产为负的困难企业）
            # 之后Pe也要这么处理，pe<=视为无效
            pb_df['pb'] = pb_df['pb'].mask(pb_df['pb'] <= 0)

            # 按日期分组计算排名
            result_dfs = []

            for date, date_df in pb_df.groupby('ymd'):
                date_df = date_df.copy()

                # 获取有效数据的数量: valid_count
                valid_mask = date_df['pb'].notna()
                valid_count = valid_mask.sum()

                if valid_count > 0:
                    # 对有效数据计算百分制得分
                    valid_data = date_df.loc[valid_mask].copy()

                    if reverse:
                        # PB越低分越高（价值因子）
                        valid_data['pb_rank'] = valid_data['pb'].rank(method='min', ascending=True)
                    else:
                        valid_data['pb_rank'] = valid_data['pb'].rank(method='min', ascending=False)

                    max_rank = valid_data['pb_rank'].max()
                    valid_data['pb_score'] = (100.0 if max_rank == 1 else (
                                1 + 99 * (max_rank - valid_data['pb_rank']) / (max_rank - 1)).round(2))
                    # 将得分合并回原数据框
                    for idx in valid_data.index:
                        date_df.loc[idx, 'pb_score'] = valid_data.loc[idx, 'pb_score']

                # 无效数据给0分（简单处理）
                date_df.loc[~valid_mask, 'pb_score'] = 0.0

                result_dfs.append(date_df[['ymd', 'stock_code', 'pb_score']])

            result_df = pd.concat(result_dfs, ignore_index=True)
            logger.info(f"PB因子百分制计算完成：共{len(result_df)}条记录")

            # 保存到缓存
            if save_to_cache:
                self.cached_factors['pb'] = result_df.copy()

            return result_df

        except Exception as e:
            logger.error(f"计算PB因子失败：{str(e)}")
            return pd.DataFrame(columns=['ymd', 'stock_code', 'pb_score'])


    @timing_decorator
    def zt_factor_score(self, start_date, end_date, lookback_days=10,
                        type_weight=None, decay='exp', half_life=5,
                        streak_bonus=5, max_streak=5,
                        reverse=False, save_to_cache=True):
        """
        计算涨停因子百分制评分
        source_table: dwd_stock_zt_list
        逻辑：统计每只股票过去 lookback_days 个交易日内的涨停强度 raw_score，由三部分构成：
            1) 【涨停类型】：一字板 yizi=1.0 / T字板 tzi=0.9 / 实体板 shiti=0.8 / 炸板 zha=0.2
               （封板质量越高分越高；炸板为弱势涨停，大幅弱化但仍保留少量动量信息）；
            2) 【时间衰减】：距今越近权重越高。decay='exp' 指数衰减 exp(-age/half_life)，
               其中，age 指某次涨停事件距离"当前打分日"隔了几个交易日,
               half_life 半衰期,影响力衰减到原来一半所需要的交易日数。
               decay='linear' 线性衰减 (lookback_days-age)/lookback_days，
               decay='none' 不衰减；
            3) 【连板加成】：截至当日连续封板天数 streak（炸板打断连板），首板无加成，每多一板加 streak_bonus 分，封顶 max_streak 板
               （连板高度是短线最强信号，边际递增）。
                连板加成 = (连板高度 - 1) × streak_bonus，封顶 max_streak
                streak_bonus：每一板值多少分
                max_streak：连板加成的封顶板数（防止极端值垄断）
        raw_score(t) = Σ [ 涨停类型权重 × 时间衰减权重 ]   ← 对窗口内每次涨停求和
                       + 连板加成                       ← 独立相加
        每日截面上对 raw_score 排名映射到 [1,100]：
            reverse=False（默认）：raw_score 越大，排名越靠前，得分越高；
            reverse=True：反向打分（用于观察涨停后的反转/回落效应）。
        异常值处理：
            - zt_type 缺失的涨停记录按实体板 shiti=0.8 计；
            - 区间内无任何涨停记录的股票得分 0（与 pb_score 的无效=0 口径一致）；
            - 仅炸板(zha)无封板的股票 raw_score 很低，截面排名自然靠后。
        股票池：以 ods_stock_code_daily_insight（每日已上市股票码表）为全量底表，
            窗口内无涨停记录的股票 raw_score 补 0，保证输出覆盖全市场，
            与 pb_score 等因子的股票池口径一致，便于合成。
        """
        try:
            if type_weight is None:
                type_weight = {'yizi': 1.0, 'tzi': 0.9, 'shiti': 0.8, 'zha': 0.2}

            # ========== 1. 交易日与目标区间 ==========
            query_start = (pd.to_datetime(start_date)
                           - pd.Timedelta(days=lookback_days * 2 + 20)).strftime('%Y%m%d')
            all_days = self.get_trading_days(query_start, end_date)
            if not all_days:
                return pd.DataFrame(columns=['ymd', 'stock_code', 'zt_score'])

            start_idx = next((i for i, d in enumerate(all_days) if d >= start_date), None)
            end_idx = next((i for i in range(len(all_days) - 1, -1, -1) if all_days[i] <= end_date), None)
            if start_idx is None or end_idx is None:
                return pd.DataFrame(columns=['ymd', 'stock_code', 'zt_score'])

            target_days = all_days[start_idx:end_idx + 1]
            # 连板计算需要额外回溯（连板最长可能超过 lookback_days）
            earliest_idx = max(0, start_idx - lookback_days - max_streak)
            query_start_zt = all_days[earliest_idx]

            # ========== 2. 读取涨停数据 ==========
            zt_df = Mysql_Utils.data_from_mysql_to_dataframe(
                user=self.user, password=self.password, host=self.host, database=self.database,
                table_name='dwd_stock_zt_list',
                start_date=query_start_zt, end_date=end_date,
                cols=['ymd', 'stock_code', 'zt_type']
            )
            if zt_df.empty:
                return pd.DataFrame(columns=['ymd', 'stock_code', 'zt_score'])

            zt_df['ymd'] = pd.to_datetime(zt_df['ymd']).dt.strftime('%Y%m%d')
            # zt_type 缺失按实体板计
            zt_df['type_w'] = zt_df['zt_type'].map(type_weight).fillna(type_weight['shiti'])
            # 封板标记：炸板不算封板（用于连板计算，炸板会打断连板）
            zt_df['is_sealed'] = (zt_df['zt_type'] != 'zha').astype(int)

            # ========== 3. 构建事件矩阵（行=交易日，列=股票） ==========
            event = zt_df.pivot_table(index='ymd', columns='stock_code',
                                      values='type_w', aggfunc='max')
            event = event.reindex(index=all_days).fillna(0)

            sealed = zt_df.pivot_table(index='ymd', columns='stock_code',
                                       values='is_sealed', aggfunc='max')
            sealed = sealed.reindex(index=all_days).fillna(0)

            # ========== 4. 时间衰减加权的涨停强度 ==========
            lags = np.arange(lookback_days)
            if decay == 'exp':
                decay_w = np.exp(-lags / half_life)
            elif decay == 'linear':
                decay_w = (lookback_days - lags) / lookback_days
            else:  # 'none'
                decay_w = np.ones(lookback_days)

            # raw = Σ_lag 事件权重(lag天前) × 衰减(lag)，向量化实现
            raw = pd.DataFrame(0.0, index=all_days, columns=event.columns)
            for lag in range(lookback_days):
                raw = raw.add(event.shift(lag).fillna(0) * decay_w[lag], fill_value=0)

            # ========== 5. 连板加成 ==========
            def _streak(s):
                # 截至当日的连续封板天数：0/1 序列上的连续1计数
                return s * s.groupby((s == 0).cumsum()).cumsum()

            streak = sealed.apply(_streak, axis=0)
            # 首板不加成，每多一板 +streak_bonus，封顶 max_streak 板
            raw = raw + (streak - 1).clip(lower=0).clip(upper=max_streak - 1) * streak_bonus

            # ========== 6. 截取目标区间并转长格式 ==========
            target_raw = raw.loc[target_days]
            long_df = (target_raw.rename_axis('ymd')
                       .reset_index()
                       .melt(id_vars='ymd', var_name='stock_code', value_name='raw_score'))

            # ========== 6.1 取全量股票底表（每日已上市股票） ==========
            universe_df = Mysql_Utils.data_from_mysql_to_dataframe(
                user=self.user, password=self.password, host=self.host, database=self.database,
                table_name='ods_stock_code_daily_insight',
                start_date=target_days[0], end_date=target_days[-1],
                cols=['ymd', 'stock_code']
            )
            if universe_df.empty:
                # 码表不可用时退化为只输出有涨停记录的股票
                logger.warning("ods_stock_code_daily_insight 无数据，因子仅覆盖窗口内有涨停记录的股票")
            else:
                universe_df['ymd'] = pd.to_datetime(universe_df['ymd']).dt.strftime('%Y%m%d')
                universe_df = universe_df[['ymd', 'stock_code']].drop_duplicates()
                # 左连接到底表：窗口内无涨停记录的股票 raw_score 补 0
                long_df = universe_df.merge(long_df, on=['ymd', 'stock_code'], how='left')
                long_df['raw_score'] = long_df['raw_score'].fillna(0)

            # ========== 7. 每日截面排名 → [1,100]，无涨停记录=0 ==========
            result_dfs = []
            for date, date_df in long_df.groupby('ymd'):
                date_df = date_df.copy()
                valid_mask = date_df['raw_score'] > 0
                valid_count = valid_mask.sum()

                if valid_count > 0:
                    valid = date_df.loc[valid_mask].copy()
                    # rank 升序：raw 越大 rank 越大
                    valid['raw_rank'] = valid['raw_score'].rank(method='min', ascending=True)
                    max_rank = valid['raw_rank'].max()

                    if max_rank == 1:
                        valid['zt_score'] = 100.0
                    elif reverse:
                        # 反向：raw 越大得分越低
                        valid['zt_score'] = (1 + 99 * (max_rank - valid['raw_rank'])
                                             / (max_rank - 1)).round(2)
                    else:
                        # 正向：raw 越大得分越高
                        valid['zt_score'] = (1 + 99 * (valid['raw_rank'] - 1)
                                             / (max_rank - 1)).round(2)

                    date_df.loc[valid.index, 'zt_score'] = valid['zt_score']

                date_df.loc[~valid_mask, 'zt_score'] = 0.0
                result_dfs.append(date_df[['ymd', 'stock_code', 'zt_score']])

            result_df = pd.concat(result_dfs, ignore_index=True)
            logger.info(f"涨停因子百分制计算完成：共{len(result_df)}条记录")

            if save_to_cache:
                self.cached_factors['zt'] = result_df.copy()

            return result_df

        except Exception as e:
            logger.error(f"计算涨停因子失败：{str(e)}")
            import traceback
            logger.error(traceback.format_exc())
            return pd.DataFrame(columns=['ymd', 'stock_code', 'zt_score'])


    @timing_decorator
    def shareholder_factor_score(self, start_date, end_date, save_to_cache=True):
        """
        计算股东户数因子百分制评分（0-100分）
        source_table: dwd_shareholder_num_daily
        评分逻辑（三阶段）：
        1) 【截面分位基础分】：每日在全部股票内，对 latest_qoq_sh
           （季度对齐环比%）升序排名——股东数降幅越大排名越靠前——映射到 [1,100]。
           截面排名而非固定 sigmoid，保证不同交易日的得分分布可比（与 pb_score 口径一致）；
        2) 【新鲜度衰减】：score × (0.5 + 0.5 × fresh_weight)
           fresh_weight = exp(-days_since_load/10)，刚披露权重 1.0，之后指数衰减，
           陈旧数据保底 50%（季度数据本身时效性有限，不清零）；
        3) 【边际加速】：latest_mom_sh < 0（季内最新一次披露仍在减少）→ 得分 × 1.1，
           体现"筹码持续集中"的确认信号。
        shareholder_score(t) = ( 1 + 99 × (max_rank − qoq_rank) / (max_rank − 1) )  ← 第1阶段：截面分位基础分
                               × ( 0.5 + 0.5 × exp(−days_since_load / 10) )         ← 第2阶段：新鲜度衰减（保底0.5）
                               × 1.1（若 latest_mom_sh < 0，否则 × 1.0）              ← 第3阶段：边际加速
                               全程封顶 100
        其中：qoq_rank = 当日截面内 latest_qoq_sh 升序排名（降幅最大者 rank=1）；
              max_rank = 当日参与排名的股票总数。
        股票池（重要）：全市场覆盖。dwd_shareholder_num_daily 是每日对全量股票的
           前向填充快照（5000+ 只，绝大多数股票的值为最近一次披露，陈旧度由
           days_since_load / fresh_weight 刻画）；仅过滤 latest_qoq_sh 为 NULL 的股票
           （首次披露、无季度基期，align_flag='first'），这类股票当日不参与打分。
           与其他因子（pb/zt）输出同为全市场口径，可直接按 (ymd, stock_code) 合成。
        数据特性提示：股东数披露随财报季聚集（4月底/8月底/10月底为高峰），
           因子信号强度呈脉冲式，回测时建议按月份分层观察 IC。
        异常值处理：
           - latest_qoq_sh 缺失的股票跳过，不出现在输出中；
           - 加速系数作用后封顶 100 分。
        """
        try:
            # 获取股东数据（新宽表：每日前向填充 + 新鲜度特征）
            shareholder_df = Mysql_Utils.data_from_mysql_to_dataframe(
                user=self.user,
                password=self.password,
                host=self.host,
                database=self.database,
                table_name='dwd_shareholder_num_daily',
                start_date=start_date,
                end_date=end_date,
                cols=['ymd', 'stock_code', 'latest_qoq_sh', 'latest_mom_sh',
                      'days_since_load', 'fresh_weight']
            )

            if shareholder_df.empty:
                result_df = pd.DataFrame(columns=['ymd', 'stock_code', 'shareholder_score'])
            else:
                # 转换数值
                for col in ['latest_qoq_sh', 'latest_mom_sh', 'days_since_load', 'fresh_weight']:
                    shareholder_df[col] = pd.to_numeric(shareholder_df[col], errors='coerce')

                # 仅过滤无有效环比的股票（首次披露、无季度基期），其余全量参与
                shareholder_df = shareholder_df[shareholder_df['latest_qoq_sh'].notna()].copy()

                # ========== 1. 截面分位基础分 [1,100] ==========
                # qoq 越小（户数降幅越大）→ rank 越靠前 → 得分越高
                shareholder_df['qoq_rank'] = shareholder_df.groupby('ymd')['latest_qoq_sh'].rank(
                    method='min', ascending=True)
                shareholder_df['max_rank'] = shareholder_df.groupby('ymd')['qoq_rank'].transform('max')

                shareholder_df['base_score'] = 100.0
                mask_multi = shareholder_df['max_rank'] > 1
                # rank=1（户数降幅最大）→ 100 分；rank=max（户数增加最多）→ 1 分
                shareholder_df.loc[mask_multi, 'base_score'] = (
                        1 + 99 * (shareholder_df.loc[mask_multi, 'max_rank']
                                  - shareholder_df.loc[mask_multi, 'qoq_rank'])
                        / (shareholder_df.loc[mask_multi, 'max_rank'] - 1)
                ).round(2)

                # ========== 2. 新鲜度衰减系数：0.5 ~ 1.0 ==========
                shareholder_df['fresh_coef'] = (
                        0.5 + 0.5 * shareholder_df['fresh_weight'].fillna(0)
                ).clip(upper=1.0)

                shareholder_df['shareholder_score'] = (
                        shareholder_df['base_score'] * shareholder_df['fresh_coef']
                )

                # ========== 3. 边际加速：季内最新披露仍在减少 → ×1.1 ==========
                mask_accel = shareholder_df['latest_mom_sh'] < 0
                shareholder_df.loc[mask_accel, 'shareholder_score'] = (
                        shareholder_df.loc[mask_accel, 'shareholder_score'] * 1.1
                ).clip(upper=100)

                shareholder_df['shareholder_score'] = shareholder_df['shareholder_score'].round(2)

                result_df = shareholder_df[['ymd', 'stock_code', 'shareholder_score']]

            logger.info(f"股东人数因子计算完成：共{len(result_df)}条记录")

            if save_to_cache:
                self.cached_factors['shareholder'] = result_df.copy()

            return result_df

        except Exception as e:
            logger.error(f"计算股东数因子失败：{str(e)}")
            return pd.DataFrame(columns=['ymd', 'stock_code', 'shareholder_score'])


    @timing_decorator
    def volume_shrink_factor(self, start_date, end_date, baseline='ma20',
                             min_streak=3, max_streak=5,
                             reverse=False, save_to_cache=True):
        """
        计算连续缩量因子百分制评分（0-100分）
        source_table: dwd_stock_technical_indicators
        定义：连续缩量 = 截至今日，连续 min_streak 个交易日以上，每日成交量均低于均量基准线；
              窗口内一旦某天放量（超均线），连续计数立刻清零重新积累。
        计算公式：
            shortfall(t) = max(0, -volume_vs_maXX(t))        ← 当日低于均量的幅度(%)，未低于记 0
            S(t)         = 截至今日连续低于均量的天数（放量日清零，封顶 max_streak）
            raw(t)       = Σ_{lag=0}^{S(t)-1} shortfall(t-lag)  ← 只累计"当前连续段"的缩量深度
            raw(t)       = 0，若 S(t) < min_streak               ← 新一段不足 min_streak 天判 0
            raw(t) 的物理含义：当前连缩段内"累计低于均量的百分比总和"，单位是"百分点·天"。
            raw(t) 把两个维度压成一个数：连得久（S 大）和缩得狠（shortfall 大）都会推高 raw
        参数：
            baseline: 均量基准线，'ma5'（最松）/ 'ma20'（推荐）。
                      注意：偏离度只有 ma5/ma20 预计算，ma60 不可用；
            min_streak: 连续缩量的最少天数，默认 3（放量打断后重新积累不足此天数 → 0 分）；
            max_streak: 连续缩量累计封顶天数，默认 5（更早的缩量不再额外加分；
                        想不清封顶可传大值如 20）；
        每日截面上对 raw_score 排名映射到 [1,100]：
            raw=0（未达 min_streak）得 0 分；raw 越大（缩量越深、连续越久）得分越高；
            reverse=True 反向。
        示例（每天缩量幅度 5%，min_streak=3）：
            5天全缩        → S=5, raw=25，高分
            缩缩放缩缩     → S=2, raw=0（第3天放量清零，新段不足3天）
            5天全缩后又缩2天 → S=5(封顶), raw=最近5天累计，高分
        异常值处理：
            - 基准均线为 NULL（上市初期）视为未低于均量（不打断也不加分）；
            - 停牌日无数据，视为段外（打断连续），属合理处理。
        """
        try:
            vs_col = {'ma5': 'volume_vs_ma5', 'ma20': 'volume_vs_ma20'}.get(baseline)
            if vs_col is None:
                raise ValueError(f"baseline 只支持 'ma5'/'ma20'（偏离度未预计算 ma60），收到: {baseline}")

            # ========== 1. 交易日与目标区间 ==========
            query_start = (pd.to_datetime(start_date)
                           - pd.Timedelta(days=max_streak * 2 + 20)).strftime('%Y%m%d')
            all_days = self.get_trading_days(query_start, end_date)
            if not all_days:
                return pd.DataFrame(columns=['ymd', 'stock_code', 'volume_shrink_score'])

            start_idx = next((i for i, d in enumerate(all_days) if d >= start_date), None)
            end_idx = next((i for i in range(len(all_days) - 1, -1, -1) if all_days[i] <= end_date), None)
            if start_idx is None or end_idx is None:
                return pd.DataFrame(columns=['ymd', 'stock_code', 'volume_shrink_score'])

            target_days = all_days[start_idx:end_idx + 1]
            # 深度累计最多回溯 max_streak 天
            earliest_idx = max(0, start_idx - max_streak)
            query_start_data = all_days[earliest_idx]

            # ========== 2. 读取偏离度数据 ==========
            tech_df = Mysql_Utils.data_from_mysql_to_dataframe(
                user=self.user, password=self.password, host=self.host, database=self.database,
                table_name='dwd_stock_technical_indicators',
                start_date=query_start_data, end_date=end_date,
                cols=['ymd', 'stock_code', vs_col]
            )
            if tech_df.empty:
                return pd.DataFrame(columns=['ymd', 'stock_code', 'volume_shrink_score'])

            tech_df['ymd'] = pd.to_datetime(tech_df['ymd']).dt.strftime('%Y%m%d')
            # 低于均量的幅度：vs<0 时取 -vs（正数），否则 0；NULL 视为 0
            tech_df['shortfall'] = (-tech_df[vs_col]).clip(lower=0).fillna(0)
            # 当日是否在均量下方（NULL 计为否，不打断连续也不加分）
            tech_df['is_below'] = (tech_df[vs_col] < 0).fillna(False).astype(float)

            # ========== 3. 矩阵化：连续计数 S + 分段深度累计 ==========
            short_m = tech_df.pivot_table(index='ymd', columns='stock_code',
                                          values='shortfall', aggfunc='max')
            short_m = short_m.reindex(index=all_days).fillna(0)
            below_m = tech_df.pivot_table(index='ymd', columns='stock_code',
                                          values='is_below', aggfunc='max')
            below_m = below_m.reindex(index=all_days).fillna(0)

            # S：连续低于均量的天数（放量日 below=0 → 连续计数清零），封顶 max_streak
            S = below_m.apply(lambda s: s * s.groupby((s == 0).cumsum()).cumsum(), axis=0)
            S = S.clip(upper=max_streak)

            # 分段深度：只累加"当前连续段"内每天的 shortfall
            # shortfall(t-lag) 计入 raw(t) 当且仅当 lag < S(t)（t-lag 还在当前段内）
            raw = pd.DataFrame(0.0, index=all_days, columns=short_m.columns)
            for lag in range(max_streak):
                raw = raw.add(short_m.shift(lag).fillna(0) * (S > lag), fill_value=0)

            # 连续段不足 min_streak 天 → 0 分
            raw = raw.where(S >= min_streak, 0.0)

            # ========== 4. 截目标区间、转长格式、补全市场 ==========
            target_raw = raw.loc[target_days]
            long_df = (target_raw.rename_axis('ymd')
                       .reset_index()
                       .melt(id_vars='ymd', var_name='stock_code', value_name='raw_score'))

            universe_df = Mysql_Utils.data_from_mysql_to_dataframe(
                user=self.user, password=self.password, host=self.host, database=self.database,
                table_name='ods_stock_code_daily_insight',
                start_date=target_days[0], end_date=target_days[-1],
                cols=['ymd', 'stock_code']
            )
            if universe_df.empty:
                logger.warning("ods_stock_code_daily_insight 无数据，因子仅覆盖窗口内有记录的股票")
            else:
                universe_df['ymd'] = pd.to_datetime(universe_df['ymd']).dt.strftime('%Y%m%d')
                universe_df = universe_df[['ymd', 'stock_code']].drop_duplicates()
                long_df = universe_df.merge(long_df, on=['ymd', 'stock_code'], how='left')
                long_df['raw_score'] = long_df['raw_score'].fillna(0)

            # ========== 5. 每日截面排名 → [1,100]，raw=0 得 0 分 ==========
            result_dfs = []
            for date, date_df in long_df.groupby('ymd'):
                date_df = date_df.copy()
                valid_mask = date_df['raw_score'] > 0
                if valid_mask.sum() > 0:
                    valid = date_df.loc[valid_mask].copy()
                    valid['raw_rank'] = valid['raw_score'].rank(method='min', ascending=True)
                    max_rank = valid['raw_rank'].max()
                    if max_rank == 1:
                        valid['volume_shrink_score'] = 100.0
                    elif reverse:
                        valid['volume_shrink_score'] = (1 + 99 * (max_rank - valid['raw_rank'])
                                                        / (max_rank - 1)).round(2)
                    else:
                        valid['volume_shrink_score'] = (1 + 99 * (valid['raw_rank'] - 1)
                                                        / (max_rank - 1)).round(2)
                    date_df.loc[valid.index, 'volume_shrink_score'] = valid['volume_shrink_score']
                date_df.loc[~valid_mask, 'volume_shrink_score'] = 0.0
                result_dfs.append(date_df[['ymd', 'stock_code', 'volume_shrink_score']])

            result_df = pd.concat(result_dfs, ignore_index=True)
            logger.info(f"连续缩量因子计算完成：共{len(result_df)}条记录")

            if save_to_cache:
                self.cached_factors['volume_shrink'] = result_df.copy()
            return result_df

        except Exception as e:
            logger.error(f"计算连续缩量因子失败：{str(e)}")
            import traceback
            logger.error(traceback.format_exc())
            return pd.DataFrame(columns=['ymd', 'stock_code', 'volume_shrink_score'])


    @timing_decorator
    def price_shrink_factor(self, start_date, end_date,
                            min_streak=3, max_streak=4,
                            reverse=False, save_to_cache=True):
        """
        计算连续阴线因子百分制评分（0-100分）
        source_table: ods_stock_kline_daily_ts（is_down + today_pct）
        定义：连续阴线 = 截至今日，连续 min_streak 个交易日以上，每日均为阴线（close<open）；
              一旦某天收阳，连续计数立刻清零重新积累。
        计算公式：
            down_depth(t) = max(0, -today_pct(t))            ← 当日阴线下跌幅度(%)，阳线记 0
                            （today_pct = (close-open)/open*100，阴线日自带负值）
            S(t)          = 截至今日连续阴线天数（阳线日清零，封顶 max_streak）
            raw(t)        = Σ_{lag=0}^{S(t)-1} down_depth(t-lag)  ← 只累计"当前连阴段"的累计跌幅
            raw(t)        = 0，若 S(t) < min_streak                  ← 新一段不足 min_streak 天判 0
        参数：
            min_streak: 连续阴线的最少天数，默认 3（3~4 天为经验最优区；
                        1~2 天太常见无区分度，5 天以上多为阴跌庄股）；
            max_streak: 连阴累计封顶天数，默认 4（更早的阴线不再额外加分）；
        每日截面上对 raw_score 排名映射到 [1,100]：
            raw=0（未达 min_streak）得 0 分；raw 越大（跌得越深、连阴越久）得分越高；
            reverse=True 反向（用于观察超跌反转）。
        与旧版（按连阴天数封顶打分）的区别：
            raw 为连续值（累计跌幅），消除"4连阴与8连阴同分"的并列；
            且一根阳线即清零，避免"连阴中夹阳线"的票冒充纯连阴。
        注意：
            - 阴线判定用 K 线颜色（close<open），不是涨跌幅：低开高走的票
              change_pct<0 但收阳，本因子不计入也不打断连阴；
            - 停牌日无数据，视为段外（打断连续），属合理处理。
        """
        try:
            # ========== 1. 交易日与目标区间 ==========
            query_start = (pd.to_datetime(start_date)
                           - pd.Timedelta(days=max_streak * 2 + 20)).strftime('%Y%m%d')
            all_days = self.get_trading_days(query_start, end_date)
            if not all_days:
                return pd.DataFrame(columns=['ymd', 'stock_code', 'price_shrink_score'])

            start_idx = next((i for i, d in enumerate(all_days) if d >= start_date), None)
            end_idx = next((i for i in range(len(all_days) - 1, -1, -1) if all_days[i] <= end_date), None)
            if start_idx is None or end_idx is None:
                return pd.DataFrame(columns=['ymd', 'stock_code', 'price_shrink_score'])

            target_days = all_days[start_idx:end_idx + 1]
            # 深度累计最多回溯 max_streak 天
            earliest_idx = max(0, start_idx - max_streak)
            query_start_data = all_days[earliest_idx]

            # ========== 2. 读取阴线数据 ==========
            kline_df = Mysql_Utils.data_from_mysql_to_dataframe(
                user=self.user, password=self.password, host=self.host, database=self.database,
                table_name='ods_stock_kline_daily_ts',
                start_date=query_start_data, end_date=end_date,
                cols=['ymd', 'stock_code', 'is_down', 'today_pct']
            )
            if kline_df.empty:
                return pd.DataFrame(columns=['ymd', 'stock_code', 'price_shrink_score'])

            kline_df['ymd'] = pd.to_datetime(kline_df['ymd']).dt.strftime('%Y%m%d')
            # 阴线下跌幅度：阴线日 today_pct<0 取 -today_pct（正数），阳线记 0；NULL 视为 0
            kline_df['down_depth'] = (-kline_df['today_pct']).clip(lower=0).fillna(0)
            # 阴线标记（NULL 计为否）
            kline_df['is_down_f'] = kline_df['is_down'].fillna(0).astype(float)

            # ========== 3. 矩阵化：连续计数 S + 分段深度累计 ==========
            depth_m = kline_df.pivot_table(index='ymd', columns='stock_code',
                                           values='down_depth', aggfunc='max')
            depth_m = depth_m.reindex(index=all_days).fillna(0)
            down_m = kline_df.pivot_table(index='ymd', columns='stock_code',
                                          values='is_down_f', aggfunc='max')
            down_m = down_m.reindex(index=all_days).fillna(0)

            # S：连续阴线天数（阳线日 down=0 → 清零），封顶 max_streak
            S = down_m.apply(lambda s: s * s.groupby((s == 0).cumsum()).cumsum(), axis=0)
            S = S.clip(upper=max_streak)

            # 分段深度：只累加"当前连阴段"内每天的跌幅
            raw = pd.DataFrame(0.0, index=all_days, columns=depth_m.columns)
            for lag in range(max_streak):
                raw = raw.add(depth_m.shift(lag).fillna(0) * (S > lag), fill_value=0)

            # 连阴段不足 min_streak 天 → 0 分
            raw = raw.where(S >= min_streak, 0.0)

            # ========== 4. 截目标区间、转长格式、补全市场 ==========
            target_raw = raw.loc[target_days]
            long_df = (target_raw.rename_axis('ymd')
                       .reset_index()
                       .melt(id_vars='ymd', var_name='stock_code', value_name='raw_score'))

            universe_df = Mysql_Utils.data_from_mysql_to_dataframe(
                user=self.user, password=self.password, host=self.host, database=self.database,
                table_name='ods_stock_code_daily_insight',
                start_date=target_days[0], end_date=target_days[-1],
                cols=['ymd', 'stock_code']
            )
            if universe_df.empty:
                logger.warning("ods_stock_code_daily_insight 无数据，因子仅覆盖窗口内有记录的股票")
            else:
                universe_df['ymd'] = pd.to_datetime(universe_df['ymd']).dt.strftime('%Y%m%d')
                universe_df = universe_df[['ymd', 'stock_code']].drop_duplicates()
                long_df = universe_df.merge(long_df, on=['ymd', 'stock_code'], how='left')
                long_df['raw_score'] = long_df['raw_score'].fillna(0)

            # ========== 5. 每日截面排名 → [1,100]，raw=0 得 0 分 ==========
            result_dfs = []
            for date, date_df in long_df.groupby('ymd'):
                date_df = date_df.copy()
                valid_mask = date_df['raw_score'] > 0
                if valid_mask.sum() > 0:
                    valid = date_df.loc[valid_mask].copy()
                    valid['raw_rank'] = valid['raw_score'].rank(method='min', ascending=True)
                    max_rank = valid['raw_rank'].max()
                    if max_rank == 1:
                        valid['price_shrink_score'] = 100.0
                    elif reverse:
                        valid['price_shrink_score'] = (1 + 99 * (max_rank - valid['raw_rank'])
                                                       / (max_rank - 1)).round(2)
                    else:
                        valid['price_shrink_score'] = (1 + 99 * (valid['raw_rank'] - 1)
                                                       / (max_rank - 1)).round(2)
                    date_df.loc[valid.index, 'price_shrink_score'] = valid['price_shrink_score']
                date_df.loc[~valid_mask, 'price_shrink_score'] = 0.0
                result_dfs.append(date_df[['ymd', 'stock_code', 'price_shrink_score']])

            result_df = pd.concat(result_dfs, ignore_index=True)
            logger.info(f"连续阴线因子计算完成：共{len(result_df)}条记录")

            if save_to_cache:
                self.cached_factors['price_shrink'] = result_df.copy()
            return result_df

        except Exception as e:
            logger.error(f"计算连续阴线因子失败：{str(e)}")
            import traceback
            logger.error(traceback.format_exc())
            return pd.DataFrame(columns=['ymd', 'stock_code', 'price_shrink_score'])


    # @timing_decorator
    # def shrink_down_combo_factor(self, start_date, end_date,
    #                              baseline='ma20',
    #                              min_streak_vol=3, max_streak_vol=5,
    #                              min_streak_down=3, max_streak_down=4,
    #                              combine='geo',
    #                              reverse=False, save_to_cache=True):
    #     """
    #     计算"连缩量且连阴线"组合因子百分制评分（0-100分）
    #     source_table: dwd_stock_technical_indicators（量） + ods_stock_kline_daily_ts（价）
    #     定义（双条件同时满足才纳入）：
    #         条件1（量）：截至今日连续 min_streak_vol 天以上，每日成交量低于均量基准线
    #                     （放量日清零，深度=低于均量的幅度%累计，封顶 max_streak_vol 天）；
    #         条件2（价）：截至今日连续 min_streak_down 天以上，每日均为阴线（close<open，
    #                     阳线日清零，深度=阴线实体跌幅%累计，封顶 max_streak_down 天）；
    #         任一端不满足 → 整体 0 分（不输出）。
    #     计算公式（两步）：
    #         第一步（两端各自的段内深度）：
    #             raw_vol(t)  = Σ_{lag=0}^{S_vol(t)-1}  shortfall(t-lag)，S_vol  < min_streak_vol  记 0
    #             raw_down(t) = Σ_{lag=0}^{S_down(t)-1} down_depth(t-lag)，S_down < min_streak_down 记 0
    #         第二步（在双满足的股票内合成，先各自截面排名成 [1,100] 消除量纲）：
    #             combine='geo'（默认）：combo = √(vol_pct × down_pct)，几何平均——
    #                 强调"双强"，一边 100 一边 20 → 约 45 分，不会被单边拉高；
    #             combine='mean'：combo = (vol_pct + down_pct) / 2，算术平均——容忍一端偏强；
    #             combine='min'：combo = min(vol_pct, down_pct)——最严，取短板。
    #     每日输出 combo_score ∈ [0,100]；reverse=True 在双满足集合内整体反向。
    #     注意：
    #         - 价端为 K 线颜色口径（阴线 is_down），假阳线（收阳但实际下跌）会打断连阴；
    #         - 停牌日两端均无数据，同时打断两边的连续计数；
    #         - 双条件都满足的股票通常每天只有几十到几百只（单条件可能上千），
    #           输出不补全 0 分股票——"未双满足"与"很差"在此因子中同义；
    #         - 若某交易日双满足的股票只有 1 只，该票 vol_pct/down_pct 直接给 100。
    #     """
    #     try:
    #         import numpy as np
    #
    #         vs_col = {'ma5': 'volume_vs_ma5', 'ma20': 'volume_vs_ma20'}.get(baseline)
    #         if vs_col is None:
    #             raise ValueError(f"baseline 只支持 'ma5'/'ma20'，收到: {baseline}")
    #         if combine not in ('geo', 'mean', 'min'):
    #             raise ValueError(f"combine 必须是 'geo'/'mean'/'min'，收到: {combine}")
    #
    #         backtrack = max(max_streak_vol, max_streak_down)
    #
    #         # ========== 1. 交易日与目标区间 ==========
    #         query_start = (pd.to_datetime(start_date)
    #                        - pd.Timedelta(days=backtrack * 2 + 20)).strftime('%Y%m%d')
    #         all_days = self.get_trading_days(query_start, end_date)
    #         if not all_days:
    #             return pd.DataFrame(columns=['ymd', 'stock_code', 'combo_score'])
    #
    #         start_idx = next((i for i, d in enumerate(all_days) if d >= start_date), None)
    #         end_idx = next((i for i in range(len(all_days) - 1, -1, -1) if all_days[i] <= end_date), None)
    #         if start_idx is None or end_idx is None:
    #             return pd.DataFrame(columns=['ymd', 'stock_code', 'combo_score'])
    #
    #         target_days = all_days[start_idx:end_idx + 1]
    #         earliest_idx = max(0, start_idx - backtrack)
    #         query_start_data = all_days[earliest_idx]
    #
    #         # ========== 2a. 量端数据 ==========
    #         tech_df = Mysql_Utils.data_from_mysql_to_dataframe(
    #             user=self.user, password=self.password, host=self.host, database=self.database,
    #             table_name='dwd_stock_technical_indicators',
    #             start_date=query_start_data, end_date=end_date,
    #             cols=['ymd', 'stock_code', vs_col]
    #         )
    #         if tech_df.empty:
    #             return pd.DataFrame(columns=['ymd', 'stock_code', 'combo_score'])
    #
    #         tech_df['ymd'] = pd.to_datetime(tech_df['ymd']).dt.strftime('%Y%m%d')
    #         tech_df['shortfall'] = (-tech_df[vs_col]).clip(lower=0).fillna(0)
    #         tech_df['is_below'] = (tech_df[vs_col] < 0).fillna(False).astype(float)
    #
    #         # ========== 2b. 价端数据（K线颜色口径，含 today_pct 实体跌幅） ==========
    #         kline_df = Mysql_Utils.data_from_mysql_to_dataframe(
    #             user=self.user, password=self.password, host=self.host, database=self.database,
    #             table_name='ods_stock_kline_daily_ts',
    #             start_date=query_start_data, end_date=end_date,
    #             cols=['ymd', 'stock_code', 'is_down', 'today_pct']
    #         )
    #         if kline_df.empty:
    #             return pd.DataFrame(columns=['ymd', 'stock_code', 'combo_score'])
    #
    #         kline_df['ymd'] = pd.to_datetime(kline_df['ymd']).dt.strftime('%Y%m%d')
    #         kline_df['down_depth'] = (-kline_df['today_pct']).clip(lower=0).fillna(0)
    #         kline_df['is_down_f'] = kline_df['is_down'].fillna(0).astype(float)
    #
    #         # ========== 3. 两端矩阵 + 各自的 S / raw ==========
    #         def _seg_depth(flag_m, depth_m, max_streak, min_streak):
    #             """S 连续计数（清零+封顶）→ 当前段深度累计 → 不足 min_streak 判 0"""
    #             S = flag_m.apply(lambda s: s * s.groupby((s == 0).cumsum()).cumsum(), axis=0)
    #             S = S.clip(upper=max_streak)
    #             raw = pd.DataFrame(0.0, index=flag_m.index, columns=flag_m.columns)
    #             for lag in range(max_streak):
    #                 raw = raw.add(depth_m.shift(lag).fillna(0) * (S > lag), fill_value=0)
    #             return raw.where(S >= min_streak, 0.0)
    #
    #         short_m = tech_df.pivot_table(index='ymd', columns='stock_code',
    #                                       values='shortfall', aggfunc='max')
    #         short_m = short_m.reindex(index=all_days).fillna(0)
    #         below_m = tech_df.pivot_table(index='ymd', columns='stock_code',
    #                                       values='is_below', aggfunc='max')
    #         below_m = below_m.reindex(index=all_days).fillna(0)
    #
    #         depth_m = kline_df.pivot_table(index='ymd', columns='stock_code',
    #                                        values='down_depth', aggfunc='max')
    #         depth_m = depth_m.reindex(index=all_days).fillna(0)
    #         down_m = kline_df.pivot_table(index='ymd', columns='stock_code',
    #                                       values='is_down_f', aggfunc='max')
    #         down_m = down_m.reindex(index=all_days).fillna(0)
    #
    #         raw_vol = _seg_depth(below_m, short_m, max_streak_vol, min_streak_vol)
    #         raw_down = _seg_depth(down_m, depth_m, max_streak_down, min_streak_down)
    #
    #         # ========== 4. 截目标区间、转长格式、双条件合并 ==========
    #         vol_long = (raw_vol.loc[target_days].rename_axis('ymd').reset_index()
    #                     .melt(id_vars='ymd', var_name='stock_code', value_name='raw_vol'))
    #         down_long = (raw_down.loc[target_days].rename_axis('ymd').reset_index()
    #                      .melt(id_vars='ymd', var_name='stock_code', value_name='raw_down'))
    #
    #         combo_long = vol_long.merge(down_long, on=['ymd', 'stock_code'], how='inner')
    #         # 双条件门槛：任一端 raw=0（未达 min_streak 或无深度）→ 剔除
    #         combo_long = combo_long[(combo_long['raw_vol'] > 0) & (combo_long['raw_down'] > 0)].copy()
    #
    #         if combo_long.empty:
    #             logger.warning("无同时满足连缩与连阴的股票，组合因子输出为空")
    #             result_df = pd.DataFrame(columns=['ymd', 'stock_code', 'combo_score'])
    #         else:
    #             # 在双满足集合内分别截面排名
    #             combo_long['vol_rank'] = combo_long.groupby('ymd')['raw_vol'].rank(method='min')
    #             combo_long['down_rank'] = combo_long.groupby('ymd')['raw_down'].rank(method='min')
    #
    #             # 各自映射到 [1,100]（向量化；当日仅 1 只时给满分，避免除零）
    #             grp_v = combo_long.groupby('ymd')['vol_rank']
    #             grp_d = combo_long.groupby('ymd')['down_rank']
    #
    #             combo_long['vol_pct'] = (1 + 99 * (combo_long['vol_rank'] - 1)
    #                                      / (grp_v.transform('max') - 1)).round(2)
    #             combo_long['down_pct'] = (1 + 99 * (combo_long['down_rank'] - 1)
    #                                       / (grp_d.transform('max') - 1)).round(2)
    #
    #             combo_long.loc[grp_v.transform('max') == 1, 'vol_pct'] = 100.0
    #             combo_long.loc[grp_d.transform('max') == 1, 'down_pct'] = 100.0
    #
    #             # 合成
    #             if combine == 'geo':
    #                 combo_long['combo_score'] = np.sqrt(combo_long['vol_pct']
    #                                                     * combo_long['down_pct']).round(2)
    #             elif combine == 'mean':
    #                 combo_long['combo_score'] = ((combo_long['vol_pct']
    #                                               + combo_long['down_pct']) / 2).round(2)
    #             else:  # 'min'
    #                 combo_long['combo_score'] = combo_long[['vol_pct', 'down_pct']].min(axis=1).round(2)
    #
    #             if reverse:
    #                 combo_long['combo_score'] = (101 - combo_long['combo_score']).clip(1, 100).round(2)
    #
    #             result_df = combo_long[['ymd', 'stock_code', 'combo_score']]
    #
    #         logger.info(f"连缩量且连阴线组合因子计算完成：共{len(result_df)}条记录")
    #
    #         if save_to_cache:
    #             self.cached_factors['shrink_down'] = result_df.copy()
    #         return result_df
    #
    #     except Exception as e:
    #         logger.error(f"计算组合因子失败：{str(e)}")
    #         import traceback
    #         logger.error(traceback.format_exc())
    #         return pd.DataFrame(columns=['ymd', 'stock_code', 'combo_score'])


    @timing_decorator
    def chip_concentration_score(self, start_date, end_date, reverse=False, save_to_cache=True):
        """
        计算筹码集中度因子百分制评分（0-100分）
        source_table: ods_stock_chouma_insight
        逻辑（静态密度）：
            concentration(t) = (cost_85pct - cost_15pct) / (cost_85pct + cost_15pct)
            物理含义：85%分位与15%分位持仓成本的相对宽度，越小说明筹码越密集
            （业界标准口径，避免用 max/min 极值，抗异常成交）。
            每日截面上对 concentration 排名映射到 [1,100]：
            reverse=False（默认）：concentration 越小（越密集）→ 得分越高；
            reverse=True：反向（用于检验密集是否反而是利空）。
        异常值处理：
            - cost_85pct <= cost_15pct 或缺失 → 当日该票不参与打分（0分）；
            - 分母加 1e-6 防除零。
        注意：集中度与低换手率天然相关，需与 volume_shrink 因子做相关性/增量检验。
        """
        try:
            chouma_df = Mysql_Utils.data_from_mysql_to_dataframe(
                user=self.user, password=self.password, host=self.host, database=self.database,
                table_name='ods_stock_chouma_insight',
                start_date=start_date, end_date=end_date,
                cols=['ymd', 'stock_code', 'cost_15pct', 'cost_85pct']
            )

            if chouma_df.empty:
                return pd.DataFrame(columns=['ymd', 'stock_code', 'chip_concentration_score'])

            for col in ['cost_15pct', 'cost_85pct']:
                chouma_df[col] = pd.to_numeric(chouma_df[col], errors='coerce')

            # 有效样本：分位严格递增且为正
            valid_mask = (chouma_df['cost_85pct'] > chouma_df['cost_15pct']) & \
                         (chouma_df['cost_15pct'] > 0)
            chouma_df = chouma_df[valid_mask].copy()

            chouma_df['concentration'] = (
                    (chouma_df['cost_85pct'] - chouma_df['cost_15pct']) /
                    (chouma_df['cost_85pct'] + chouma_df['cost_15pct'] + 1e-6)
            )

            # 截面排名 → [1,100]
            chouma_df['conc_rank'] = chouma_df.groupby('ymd')['concentration'].rank(
                method='min', ascending=not reverse)
            chouma_df['max_rank'] = chouma_df.groupby('ymd')['conc_rank'].transform('max')

            chouma_df['chip_concentration_score'] = 100.0
            mask_multi = chouma_df['max_rank'] > 1
            chouma_df.loc[mask_multi, 'chip_concentration_score'] = (
                    1 + 99 * (chouma_df.loc[mask_multi, 'conc_rank'] - 1)
                    / (chouma_df.loc[mask_multi, 'max_rank'] - 1)
            ).round(2)

            result_df = chouma_df[['ymd', 'stock_code', 'chip_concentration_score']]

            logger.info(f"筹码集中度因子计算完成：共{len(result_df)}条记录")

            if save_to_cache:
                self.cached_factors['chip_concentration'] = result_df.copy()

            return result_df

        except Exception as e:
            logger.error(f"计算筹码集中度因子失败：{str(e)}")
            return pd.DataFrame(columns=['ymd', 'stock_code', 'chip_concentration_score'])

    @timing_decorator
    def chip_low_position_score(self, start_date, end_date, save_to_cache=True):
        """
        计算筹码低位因子百分制评分（0-100分）
        source_table: ods_stock_chouma_insight
        逻辑（价格位置）：现价在筹码密集区中的相对位置
            position(t) = (close - cost_15pct) / (cost_85pct - cost_15pct)
            position ≈ 0：现价贴近密集区下沿（85%持仓者成本高于现价，深套区，潜在反弹）
            position ≈ 1：现价贴近密集区上沿（获利抛压重）
            每日截面上对 position 升序排名映射到 [1,100]（位置越低分越高）。
        物理含义：贴近密集区下沿 = 上方全是套牢盘（抛压已释放），
            且接近主力成本底线，是"低位"的筹码口径定义（与价格口径的"创新低"不同）。
        异常值处理：
            - 密集区宽度 <= 0（一字板长期票分位数重合）→ 该票当日0分；
            - position 截断到 [0, 2]，防止停牌复牌跳变产生极端值主导排名。
        """
        try:
            chouma_df = Mysql_Utils.data_from_mysql_to_dataframe(
                user=self.user, password=self.password, host=self.host, database=self.database,
                table_name='ods_stock_chouma_insight',
                start_date=start_date, end_date=end_date,
                cols=['ymd', 'stock_code', 'close', 'cost_15pct', 'cost_85pct']
            )

            if chouma_df.empty:
                return pd.DataFrame(columns=['ymd', 'stock_code', 'chip_low_position_score'])

            for col in ['close', 'cost_15pct', 'cost_85pct']:
                chouma_df[col] = pd.to_numeric(chouma_df[col], errors='coerce')

            width = chouma_df['cost_85pct'] - chouma_df['cost_15pct']
            valid_mask = (width > 0) & (chouma_df['close'] > 0)
            chouma_df = chouma_df[valid_mask].copy()

            chouma_df['position'] = ((chouma_df['close'] - chouma_df['cost_15pct']) / width).clip(0, 2)

            # 位置越低分越高
            chouma_df['pos_rank'] = chouma_df.groupby('ymd')['position'].rank(method='min')
            chouma_df['max_rank'] = chouma_df.groupby('ymd')['pos_rank'].transform('max')

            chouma_df['chip_low_position_score'] = 100.0
            mask_multi = chouma_df['max_rank'] > 1
            chouma_df.loc[mask_multi, 'chip_low_position_score'] = (
                    1 + 99 * (chouma_df.loc[mask_multi, 'max_rank'] - chouma_df.loc[mask_multi, 'pos_rank'])
                    / (chouma_df.loc[mask_multi, 'max_rank'] - 1)
            ).round(2)

            result_df = chouma_df[['ymd', 'stock_code', 'chip_low_position_score']]

            logger.info(f"筹码低位因子计算完成：共{len(result_df)}条记录")

            if save_to_cache:
                self.cached_factors['chip_low_position'] = result_df.copy()

            return result_df

        except Exception as e:
            logger.error(f"计算筹码低位因子失败：{str(e)}")
            return pd.DataFrame(columns=['ymd', 'stock_code', 'chip_low_position_score'])

    @timing_decorator
    def chip_gather_trend_score(self, start_date, end_date, lookback_days=20,
                                min_history=10, save_to_cache=True):
        """
        计算筹码集中趋势因子百分制评分（0-100分）
        source_table: ods_stock_chouma_insight
        逻辑（动态集中）：近期筹码在低价区快速集中的趋势
            第一步（集中度变化率）：
                conc_chg(t) = concentration(t) / concentration(t-lookback) - 1
                为负 = 密集区在收窄 = 筹码在集中
                （用变化率而非差值，消除不同股价量级的影响）
            第二步（低位确认，乘法交互而非硬过滤）：
                用 chip_low_position 的思路：现价贴近密集区下沿 → 确认是"低位集中"
                low_pos(t) = (close - cost_15pct) / (cost_85pct - cost_15pct)，截断[0,2]
                raw(t) = (-conc_chg) × (2 - low_pos)    ← 集中越快、位置越低，raw 越大
            第三步：每日截面对 raw 排名映射 [1,100]，无有效历史的股票0分。
        参数：
            lookback_days: 变化率窗口，默认20个交易日（约1个月吸筹周期）；
            min_history: 要求至少有 lookback 窗口内 60% 的交易日有筹码数据，否则该票该日0分
                （次新股筹码历史不足，不参与打分）。
        物理含义：密集区收窄 + 现价贴近下沿 = 高位套牢盘割肉、新资金在低位承接
            （散户割肉、主力吸筹的筹码口径画像）。
        注意：
            - 与静态密度因子（chip_concentration）区分开：本因子赚"变化"的钱，前者赚"结构"的钱；
            - winner_rate 的变化率可作为备选/叠加指标，建议先单独检验再合成。
        """
        try:
            # 回溯取数：算 lookback 日变化率需要向前多取数据
            query_start = (pd.to_datetime(start_date)
                           - pd.Timedelta(days=lookback_days * 2 + 20)).strftime('%Y%m%d')

            chouma_df = Mysql_Utils.data_from_mysql_to_dataframe(
                user=self.user, password=self.password, host=self.host, database=self.database,
                table_name='ods_stock_chouma_insight',
                start_date=query_start, end_date=end_date,
                cols=['ymd', 'stock_code', 'close', 'cost_15pct', 'cost_85pct']
            )

            if chouma_df.empty:
                return pd.DataFrame(columns=['ymd', 'stock_code', 'chip_gather_trend_score'])

            for col in ['close', 'cost_15pct', 'cost_85pct']:
                chouma_df[col] = pd.to_numeric(chouma_df[col], errors='coerce')

            chouma_df['ymd'] = pd.to_datetime(chouma_df['ymd']).dt.strftime('%Y%m%d')
            chouma_df = chouma_df.sort_values(['stock_code', 'ymd'])

            # 有效样本
            width = chouma_df['cost_85pct'] - chouma_df['cost_15pct']
            valid_mask = (width > 0) & (chouma_df['close'] > 0)
            chouma_df = chouma_df[valid_mask].copy()

            # 集中度 + 价格位置
            chouma_df['concentration'] = (width / (chouma_df['cost_85pct'] + chouma_df['cost_15pct'] + 1e-6))
            chouma_df['low_pos'] = ((chouma_df['close'] - chouma_df['cost_15pct']) / width).clip(0, 2)

            # 按股票分组算 lookback 日前的集中度（用 shift，而非 join 精确交易日，筹码数据逐日连续，够用）
            chouma_df['conc_prev'] = chouma_df.groupby('stock_code')['concentration'].shift(lookback_days)

            # 历史充足性检查：窗口内数据天数
            chouma_df['has_data'] = chouma_df['conc_prev'].notna().astype(int)
            chouma_df['hist_days'] = chouma_df.groupby('stock_code')['has_data'].transform(
                lambda s: s.rolling(lookback_days, min_periods=1).sum()
            )

            valid_hist = chouma_df['hist_days'] >= lookback_days * 0.6

            # 变化率（为负=集中），取负号使"集中"为正
            conc_chg = chouma_df['concentration'] / (chouma_df['conc_prev'] + 1e-6) - 1
            chouma_df['raw_score'] = (-conc_chg) * (2 - chouma_df['low_pos'])

            # 只保留目标区间 + 历史充足 + 变化率有效的记录
            chouma_df = chouma_df[
                (chouma_df['ymd'] >= start_date) &
                valid_hist &
                chouma_df['raw_score'].notna()
                ].copy()

            if chouma_df.empty:
                logger.warning("无有效筹码集中趋势数据")
                return pd.DataFrame(columns=['ymd', 'stock_code', 'chip_gather_trend_score'])

            # 截面排名 → [1,100]
            chouma_df['raw_rank'] = chouma_df.groupby('ymd')['raw_score'].rank(method='min')
            chouma_df['max_rank'] = chouma_df.groupby('ymd')['raw_rank'].transform('max')

            chouma_df['chip_gather_trend_score'] = 100.0
            mask_multi = chouma_df['max_rank'] > 1
            chouma_df.loc[mask_multi, 'chip_gather_trend_score'] = (
                    1 + 99 * (chouma_df.loc[mask_multi, 'raw_rank'] - 1)
                    / (chouma_df.loc[mask_multi, 'max_rank'] - 1)
            ).round(2)

            result_df = chouma_df[['ymd', 'stock_code', 'chip_gather_trend_score']]

            logger.info(f"筹码集中趋势因子计算完成：共{len(result_df)}条记录")

            if save_to_cache:
                self.cached_factors['chip_gather_trend'] = result_df.copy()

            return result_df

        except Exception as e:
            logger.error(f"计算筹码集中趋势因子失败：{str(e)}")
            import traceback
            logger.error(traceback.format_exc())
            return pd.DataFrame(columns=['ymd', 'stock_code', 'chip_gather_trend_score'])

    @timing_decorator
    def derive_shrink_down_score(self, summary_df):
        """
        派生缩量阴线合成得分（几何平均软合成）
        从 volume_shrink_score 和 price_shrink_score 派生，替代已退役的硬门槛 combo
        逻辑：√(vol × price)，单边满足给半分，双不满足为0
        """
        vol_col, price_col = 'volume_shrink_score', 'price_shrink_score'

        if vol_col not in summary_df.columns or price_col not in summary_df.columns:
            logger.warning("缺少 volume_shrink_score 或 price_shrink_score，跳过 shrink_down 派生")
            summary_df['shrink_down_score'] = 0.0
            return summary_df

        vol = summary_df[vol_col].astype(float).fillna(0)
        price = summary_df[price_col].astype(float).fillna(0)
        summary_df['shrink_down_score'] = np.sqrt(vol * price).round(2)

        logger.info(f"已派生 shrink_down_score：非零记录 {int((summary_df['shrink_down_score'] > 0).sum())} 条")
        return summary_df


    @timing_decorator
    def aggregate_factors(self, start_date, end_date, factors=None, save_to_mysql=True):
        """
        因子汇总：把缓存中的各因子得分合并成全市场宽表，写入 dwd_factor_summary。

        处理流程：
        1) 【骨架】从 ods_stock_code_daily_insight 取每日股票池；
        2) 【约定式合并】各因子 DataFrame 按 (ymd, stock_code) left join；
        3) 【派生合成】调用 derive_shrink_down_score 生成 shrink_down_score（软合成，落表）；
        4) 【落库】写入 dwd_factor_summary（INSERT IGNORE 幂等）。
        """
        try:
            # ========== 1. 骨架：每日已上市股票 ==========
            skeleton = Mysql_Utils.data_from_mysql_to_dataframe(
                user=self.user, password=self.password, host=self.host, database=self.database,
                table_name='ods_stock_code_daily_insight',
                start_date=start_date, end_date=end_date,
                cols=['ymd', 'stock_code', 'stock_name']
            )
            if skeleton.empty:
                logger.warning(f"ods_stock_code_daily_insight 无数据: {start_date}~{end_date}")
                return pd.DataFrame()

            skeleton['ymd'] = pd.to_datetime(skeleton['ymd']).dt.strftime('%Y%m%d')
            skeleton = skeleton.drop_duplicates(subset=['ymd', 'stock_code'])

            # ========== 2. 选择参与汇总的因子 ==========
            available = {k: v for k, v in self.cached_factors.items() if v is not None and not v.empty}
            if factors is not None:
                available = {k: v for k, v in available.items() if k in factors}
            if not available:
                logger.warning("缓存中没有可用因子，请先运行各因子函数")
                return pd.DataFrame()

            # ========== 3. 约定式合并各因子 ==========
            summary_df = skeleton.copy()
            score_cols = {}
            for name, df in available.items():
                cols = [c for c in df.columns if c not in ('ymd', 'stock_code')]
                if len(cols) != 1:
                    logger.warning(f"因子 {name} 的得分列不唯一（{cols}），已跳过")
                    continue
                score_col = cols[0]
                d = df[['ymd', 'stock_code', score_col]].copy()
                d['ymd'] = pd.to_datetime(d['ymd']).dt.strftime('%Y%m%d')
                summary_df = summary_df.merge(d, on=['ymd', 'stock_code'], how='left')
                score_cols[name] = score_col

            if not score_cols:
                logger.warning("没有因子成功合并")
                return pd.DataFrame()

            # ========== 4. 派生 shrink_down_score（软合成，落表） ==========
            summary_df = self.derive_shrink_down_score(summary_df)
            score_cols['shrink_down'] = 'shrink_down_score'

            # ========== 5. 落库：得分列填 0 + 日期转 YYYY-MM-DD ==========
            for col in score_cols.values():
                summary_df[col] = summary_df[col].fillna(0)
            summary_df['ymd'] = pd.to_datetime(summary_df['ymd'], format='%Y%m%d').dt.strftime('%Y-%m-%d')

            logger.info(f"因子汇总完成：共{len(summary_df)}条，因子列: {list(score_cols.values())}")

            if save_to_mysql:
                out_cols = ['ymd', 'stock_code', 'stock_name'] + list(score_cols.values())
                Mysql_Utils.data_from_dataframe_to_mysql(
                    user=self.user, password=self.password, host=self.host, database=self.database,
                    df=summary_df[out_cols],
                    table_name="dwd_factor_summary",
                    merge_on=['ymd', 'stock_code']
                )
                logger.info(f"因子汇总已保存到 dwd_factor_summary")

            return summary_df

        except Exception as e:
            logger.error(f"因子汇总失败：{str(e)}")
            import traceback
            logger.error(traceback.format_exc())
            return pd.DataFrame()


    @timing_decorator
    def compose_composite(self, start_date, end_date, weights,
                          zero_fill_factors=(),
                          weights_version='w_default', save_to_mysql=True):
        """
        合成composite：从 dwd_factor_summary 读单因子得分（含 shrink_down_score），按指定权重加权。

        与 aggregate_factors（计算+合并一体）的区别：
        - 本函数只做"合成"，单因子得分必须已落库，秒级完成
        - 换权重只需重跑本函数，不需要重算任何因子得分
        - 结果写入 mart_composite_daily（带 weights_version），同一因子得分可并存多套权重方案

        参数：
            weights: dict，如 {'pb': 0.25, 'shareholder': 0.25, 'shrink_down': 0.05, ...}
                     注意：shrink_down 现在直接读表里的 shrink_down_score 列，不再内存派生
            zero_fill_factors: 缺失按0且权重照算的门槛型因子名单（默认空）
            weights_version: 权重方案标识，用于追溯和对比
            save_to_mysql: False 时仅返回 DataFrame 便于调试
        返回：
            composite_df（ymd, stock_code, composite_score, signal_level, weights_version）
        """
        try:
            # 读骨架+全部单因子得分（含 shrink_down_score）
            score_df = Mysql_Utils.data_from_mysql_to_dataframe(
                user=self.user, password=self.password, host=self.host, database=self.database,
                table_name='dwd_factor_summary',
                start_date=start_date, end_date=end_date
            )
            if score_df.empty:
                logger.warning("dwd_factor_summary 无数据")
                return pd.DataFrame()

            score_df['ymd'] = pd.to_datetime(score_df['ymd']).dt.strftime('%Y%m%d')

            # 注意：不再这里派生 shrink_down_score，它已由 aggregate_factors 落表

            # weights 的 key 映射到得分列名
            contrib = pd.Series(0.0, index=score_df.index)
            wsum = pd.Series(0.0, index=score_df.index)
            used = {}

            for name, w in weights.items():
                col = f"{name}_score" if not name.endswith('_score') else name
                if col not in score_df.columns:
                    logger.warning(f"因子 {name}（列{col}）不在 dwd_factor_summary，已跳过")
                    continue
                used[name] = w
                valid = score_df[col].notna() & (score_df[col] > 0)
                vals = score_df[col].astype(float).fillna(0)
                if name in zero_fill_factors:
                    contrib += w * vals
                    wsum += w
                else:
                    contrib += w * vals * valid
                    wsum += w * valid

            score_df['composite_score'] = (contrib / wsum.replace(0, np.nan)).clip(0, 100).round(2)
            score_df['composite_score'] = score_df['composite_score'].fillna(0)
            score_df['signal_level'] = pd.cut(
                score_df['composite_score'],
                bins=[-1, 20, 40, 60, 80, 100],
                labels=['E', 'D', 'C', 'B', 'A']
            ).astype(str)
            score_df['weights_version'] = weights_version

            out = score_df[['ymd', 'stock_code', 'composite_score', 'signal_level', 'weights_version']].copy()
            out['ymd'] = pd.to_datetime(out['ymd'], format='%Y%m%d').dt.strftime('%Y-%m-%d')

            logger.info(f"composite合成完成：版本 {weights_version}，权重 {used}")

            if save_to_mysql:
                Mysql_Utils.data_from_dataframe_to_mysql(
                    user=self.user, password=self.password, host=self.host, database=self.database,
                    df=out, table_name='mart_composite_daily',
                    merge_on=['ymd', 'stock_code', 'weights_version']
                )
                logger.info(f"已保存到 mart_composite_daily")

            return out

        except Exception as e:
            logger.error(f"composite合成失败：{str(e)}")
            import traceback
            logger.error(traceback.format_exc())
            return pd.DataFrame()


    @script_run(script_name="factor_library.py")
    def setup(self):
        """每日跑批：计算单因子 + 合成composite（生产权重版本）"""
        start = DateUtility.next_day(-5)
        end = DateUtility.today()

        #  pb 因子计算
        self.pb_factor_score(start_date=start, end_date=end)

        #  涨停 因子计算
        self.zt_factor_score(start_date=start, end_date=end)

        #  股东数 因子计算
        self.shareholder_factor_score(start_date=start, end_date=end)

        #  成交量缩量 因子计算
        self.volume_shrink_factor(start_date=start, end_date=end)

        #  日K连续阴线 因子计算
        self.price_shrink_factor(start_date=start, end_date=end)

        #  筹码分布 因子计算
        self.chip_concentration_score(start_date=start, end_date=end)
        self.chip_low_position_score(start_date=start, end_date=end)
        self.chip_gather_trend_score(start_date=start, end_date=end)

        #  因子汇总（只合并单因子，不合成composite）
        self.aggregate_factors(start_date=start, end_date=end)

        #  composite 合成（当前生产权重）
        self.compose_composite(
            start_date=start, end_date=end,
            weights={
                'pb': 0.25, 'shareholder': 0.25, 'chip_low_position': 0.15,
                'volume_shrink': 0.15, 'zt': -0.10,
                'price_shrink': 0.05, 'chip_concentration': 0.05,
                'shrink_down': 0.05
            },
            weights_version='w_v2a'
        )


if __name__ == '__main__':
    factorlib = FactorLibrary()
    factorlib.setup()

