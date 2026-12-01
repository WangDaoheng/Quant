# 写个临时脚本 backfill_factors.py
from strategy.factor_library import FactorLibrary
from CommonProperties.DateUtility import DateUtility
from strategy.factor_library import FactorLibrary


if __name__ == '__main__':
    # factor_lib = FactorLibrary()
    #
    # # 按月分段回填，避免内存溢出
    # months = [
    #     ('20250101', '20250131'),
    #     ('20250201', '20250228'),
    #     ('20250301', '20250331'),
    #     ('20250401', '20250430'),
    #     ('20250501', '20250531'),
    #     ('20250601', '20250630'),
    #     ('20250701', '20250731'),
    #     ('20250801', '20250831'),
    #     ('20250901', '20250930'),
    #     ('20251001', '20251031'),
    #     ('20251101', '20251130'),
    #     ('20251201', '20251231')
    # ]
    #
    # for start, end in months:
    #     print(f"回填 {start} ~ {end}")
    #     factor_lib.pb_factor_score(start_date=start, end_date=end)
    #     factor_lib.zt_factor_score(start_date=start, end_date=end)
    #     factor_lib.shareholder_factor_score(start_date=start, end_date=end)
    #     factor_lib.volume_shrink_factor(start_date=start, end_date=end)
    #     factor_lib.price_shrink_factor(start_date=start, end_date=end)
    #     factor_lib.chip_concentration_score(start_date=start, end_date=end)
    #     factor_lib.chip_low_position_score(start_date=start, end_date=end)
    #     factor_lib.chip_gather_trend_score(start_date=start, end_date=end)
    #     factor_lib.aggregate_factors(start_date=start, end_date=end)
    #     factor_lib.cached_factors.clear()  # 清缓存，释放内存


    factor_lib = FactorLibrary()

    candidates = {
        'w_v2a': {'pb': 0.25, 'shareholder': 0.25, 'chip_low_position': 0.15,
                  'volume_shrink': 0.15, 'zt': -0.10, 'price_shrink': 0.05, 'chip_concentration': 0.05},
        'w_v2b': {'pb': 0.35, 'shareholder': 0.20, 'chip_low_position': 0.15,
                  'volume_shrink': 0.10, 'zt': -0.15, 'price_shrink': 0.05},
        'w_v2c': {'pb': 0.20, 'shareholder': 0.30, 'chip_low_position': 0.10,
                  'volume_shrink': 0.20, 'zt': -0.10, 'chip_concentration': 0.05},
    }

    for ver, w in candidates.items():
        factor_lib.compose_composite('20261101', '20261201', weights=w, weights_version=ver)