import os
import pandas as pd
import logging
from datetime import datetime
from sqlalchemy import create_engine, text
from pathlib import Path
import CommonProperties.Base_Properties as Base_Properties
from CommonProperties.set_config import setup_logging_config

# 配置日志
setup_logging_config()
logger = logging.getLogger(__name__)


class YmdTypeChecker:
    """扫描数据库所有表的 ymd 字段类型，输出明细报告"""

    def __init__(self):
        self.user = Base_Properties.origin_mysql_user
        self.password = Base_Properties.origin_mysql_password
        self.host = Base_Properties.origin_mysql_host
        self.database = Base_Properties.origin_mysql_database

        current_script_path = Path(__file__).resolve()
        current_dir = current_script_path.parent
        project_root = None
        while current_dir != current_dir.parent:
            if (current_dir / "CommonProperties").exists():
                project_root = current_dir
                break
            current_dir = current_dir.parent

        if not project_root or not (project_root / "CommonProperties").exists():
            raise FileNotFoundError("❌ 未找到项目根目录 Quant/（缺少 CommonProperties 目录）")

        others_dir = project_root / "Others"
        self.output_dir = others_dir / "output"
        self.output_dir.mkdir(parents=True, exist_ok=True)

        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        output_filename = f"ymd_field_types_{timestamp}.html"
        self.output_file = self.output_dir / output_filename

        print(f"数据库配置:")
        print(f"  主机: {self.host}")
        print(f"  数据库: {self.database}")
        print(f"  用户: {self.user}")
        print(f"  输出文件将保存到: {self.output_file}")
        print("-" * 50)

    def test_connection(self):
        """测试数据库连接"""
        try:
            db_url = f'mysql+pymysql://{self.user}:{self.password}@{self.host}:3306/{self.database}'
            engine = create_engine(db_url)
            with engine.connect() as connection:
                connection.execute(text("SELECT 1"))
                print("✓ 数据库连接成功")
                return True
        except Exception as e:
            print(f"✗ 数据库连接失败: {str(e)}")
            return False

    def get_all_tables(self):
        """获取数据库中的所有表名"""
        try:
            db_url = f'mysql+pymysql://{self.user}:{self.password}@{self.host}:3306/{self.database}'
            engine = create_engine(db_url)
            with engine.connect() as connection:
                result = connection.execute(text("SHOW TABLES"))
                tables = [row[0] for row in result]
            print(f"✓ 找到 {len(tables)} 张表")
            return tables
        except Exception as e:
            print(f"✗ 获取表列表失败: {str(e)}")
            return []

    def get_ymd_column_info(self, connection, table_name):
        """获取指定表的 ymd 字段信息"""
        try:
            query = text(f"""
                SELECT 
                    COLUMN_NAME,
                    DATA_TYPE,
                    COLUMN_TYPE,
                    IS_NULLABLE,
                    COLUMN_DEFAULT,
                    COLUMN_COMMENT
                FROM information_schema.COLUMNS 
                WHERE TABLE_SCHEMA = :db
                AND TABLE_NAME = :table
                AND COLUMN_NAME = 'ymd'
            """)
            result = connection.execute(query, {"db": self.database, "table": table_name})
            row = result.fetchone()

            if row:
                return {
                    'column_name': row[0],
                    'data_type': row[1],
                    'column_type': row[2],
                    'is_nullable': row[3],
                    'column_default': row[4],
                    'column_comment': row[5] or ''
                }
            return None
        except Exception as e:
            print(f"  查询 {table_name} 失败: {str(e)}")
            return None

    def check_all_tables(self):
        """扫描所有表，收集 ymd 字段信息"""
        if not self.test_connection():
            return []

        tables = self.get_all_tables()
        if not tables:
            return []

        db_url = f'mysql+pymysql://{self.user}:{self.password}@{self.host}:3306/{self.database}'
        engine = create_engine(db_url)

        results = []
        has_ymd_count = 0
        no_ymd_count = 0

        print(f"\n开始扫描 {len(tables)} 张表...")

        with engine.connect() as connection:
            for i, table in enumerate(tables, 1):
                info = self.get_ymd_column_info(connection, table)

                if info:
                    has_ymd_count += 1
                    results.append({
                        'table_name': table,
                        'has_ymd': True,
                        'data_type': info['data_type'],
                        'column_type': info['column_type'],
                        'is_nullable': info['is_nullable'],
                        'column_default': info['column_default'],
                        'column_comment': info['column_comment']
                    })
                    print(f"  [{i}/{len(tables)}] {table}: ymd → {info['column_type']}")
                else:
                    no_ymd_count += 1
                    results.append({
                        'table_name': table,
                        'has_ymd': False,
                        'data_type': '-',
                        'column_type': '-',
                        'is_nullable': '-',
                        'column_default': '-',
                        'column_comment': '-'
                    })
                    print(f"  [{i}/{len(tables)}] {table}: 无 ymd 字段")

        print(f"\n扫描完成:")
        print(f"  有 ymd 字段: {has_ymd_count} 张")
        print(f"  无 ymd 字段: {no_ymd_count} 张")

        return results

    def generate_html_report(self, results):
        """生成 HTML 报告"""
        timestamp = datetime.now().strftime('%Y-%m-%d %H:%M:%S')

        # 统计各类型数量
        type_stats = {}
        for r in results:
            if r['has_ymd']:
                t = r['data_type']
                type_stats[t] = type_stats.get(t, 0) + 1

        html_parts = []
        html_parts.append('<!DOCTYPE html>')
        html_parts.append('<html lang="zh-CN">')
        html_parts.append('<head>')
        html_parts.append('  <meta charset="UTF-8">')
        html_parts.append('  <meta name="viewport" content="width=device-width, initial-scale=1.0">')
        html_parts.append(f'  <title>ymd 字段类型检查报告 - {timestamp}</title>')
        html_parts.append('  <style>')
        html_parts.append(self._get_css_styles())
        html_parts.append('  </style>')
        html_parts.append('</head>')
        html_parts.append('<body>')

        # 头部
        html_parts.append('  <header class="report-header">')
        html_parts.append('    <h1>📊 ymd 字段类型检查报告</h1>')
        html_parts.append('    <div class="meta-info">')
        html_parts.append(f'      <p>生成时间: {timestamp}</p>')
        html_parts.append(f'      <p>数据库: {self.database} @ {self.host}</p>')
        html_parts.append(f'      <p>总表数: {len(results)}</p>')
        html_parts.append('    </div>')
        html_parts.append('  </header>')

        # 统计概览
        html_parts.append('  <div class="summary-section">')
        html_parts.append('    <h2>📈 类型统计概览</h2>')

        has_ymd = [r for r in results if r['has_ymd']]
        no_ymd = [r for r in results if not r['has_ymd']]

        html_parts.append('    <table class="summary-table">')
        html_parts.append('      <tr><th>类别</th><th>数量</th><th>占比</th></tr>')
        html_parts.append(
            f'      <tr><td>✅ 有 ymd 字段</td><td>{len(has_ymd)}</td><td>{len(has_ymd) / len(results) * 100:.1f}%</td></tr>')
        html_parts.append(
            f'      <tr><td>❌ 无 ymd 字段</td><td>{len(no_ymd)}</td><td>{len(no_ymd) / len(results) * 100:.1f}%</td></tr>')
        html_parts.append('    </table>')

        if type_stats:
            html_parts.append('    <h3 style="margin-top:20px;">ymd 字段类型分布:</h3>')
            html_parts.append('    <table class="summary-table">')
            html_parts.append('      <tr><th>数据类型</th><th>表数量</th><th>占比(有ymd的表)</th></tr>')
            for t, count in sorted(type_stats.items(), key=lambda x: -x[1]):
                pct = count / len(has_ymd) * 100 if has_ymd else 0
                html_parts.append(f'      <tr><td><code>{t}</code></td><td>{count}</td><td>{pct:.1f}%</td></tr>')
            html_parts.append('    </table>')

        html_parts.append('  </div>')

        # 明细表
        html_parts.append('  <div class="detail-section">')
        html_parts.append('    <h2>📋 明细列表</h2>')

        # 有 ymd 的表
        if has_ymd:
            html_parts.append('    <h3>✅ 有 ymd 字段的表（按类型分组）</h3>')

            # 按类型分组
            by_type = {}
            for r in has_ymd:
                t = r['data_type']
                if t not in by_type:
                    by_type[t] = []
                by_type[t].append(r)

            for t in sorted(by_type.keys()):
                tables_in_type = by_type[t]
                html_parts.append(f'    <div class="type-group">')
                html_parts.append(f'      <h4>类型: <code>{t}</code> ({len(tables_in_type)} 张表)</h4>')
                html_parts.append('      <table class="detail-table">')
                html_parts.append(
                    '        <tr><th>序号</th><th>表名</th><th>完整类型</th><th>可空</th><th>默认值</th><th>注释</th></tr>')
                for idx, r in enumerate(sorted(tables_in_type, key=lambda x: x['table_name']), 1):
                    nullable = r['is_nullable'] or 'YES'
                    nullable_class = 'null-yes' if nullable == 'YES' else 'null-no'
                    default = str(r['column_default']) if r[
                                                              'column_default'] is not None else '<em class="null-default">NULL</em>'
                    comment = r['column_comment'] or '-'

                    html_parts.append('        <tr>')
                    html_parts.append(f'          <td>{idx}</td>')
                    html_parts.append(f'          <td class="table-name">{r["table_name"]}</td>')
                    html_parts.append(f'          <td class="col-type">{r["column_type"]}</td>')
                    html_parts.append(f'          <td class="{nullable_class}">{nullable}</td>')
                    html_parts.append(f'          <td>{default}</td>')
                    html_parts.append(f'          <td class="comment">{comment}</td>')
                    html_parts.append('        </tr>')
                html_parts.append('      </table>')
                html_parts.append('    </div>')

        # 无 ymd 的表
        if no_ymd:
            html_parts.append(f'    <h3>❌ 无 ymd 字段的表（{len(no_ymd)} 张）</h3>')
            html_parts.append('    <details class="no-ymd-details">')
            html_parts.append('      <summary>点击展开查看</summary>')
            html_parts.append('      <table class="detail-table">')
            html_parts.append('        <tr><th>序号</th><th>表名</th></tr>')
            for idx, r in enumerate(sorted(no_ymd, key=lambda x: x['table_name']), 1):
                html_parts.append(f'        <tr><td>{idx}</td><td class="table-name">{r["table_name"]}</td></tr>')
            html_parts.append('      </table>')
            html_parts.append('    </details>')

        html_parts.append('  </div>')
        html_parts.append('</body>')
        html_parts.append('</html>')

        # 写入文件
        html_content = '\n'.join(html_parts)
        with open(self.output_file, 'w', encoding='utf-8') as f:
            f.write(html_content)

        print(f"\n✅ 报告已生成: {self.output_file}")

    def _get_css_styles(self):
        """返回CSS样式"""
        return """
        * { margin: 0; padding: 0; box-sizing: border-box; }
        body { font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, "Helvetica Neue", Arial, sans-serif; background: #f5f7fa; color: #333; line-height: 1.6; }

        .report-header { background: linear-gradient(135deg, #667eea 0%, #764ba2 100%); color: white; padding: 40px; text-align: center; }
        .report-header h1 { font-size: 2.2em; margin-bottom: 15px; }
        .meta-info { opacity: 0.9; font-size: 0.95em; }
        .meta-info p { margin: 5px 0; }

        .summary-section { background: white; margin: 20px auto; max-width: 1200px; padding: 30px; border-radius: 12px; box-shadow: 0 2px 8px rgba(0,0,0,0.1); }
        .summary-section h2 { color: #667eea; margin-bottom: 20px; }
        .summary-section h3 { color: #555; margin: 20px 0 10px; }
        .summary-table { width: 100%; border-collapse: collapse; }
        .summary-table th { background: #f8f9fa; padding: 12px; text-align: left; font-weight: 600; border-bottom: 2px solid #e9ecef; }
        .summary-table td { padding: 12px; border-bottom: 1px solid #e9ecef; }
        .summary-table code { background: #eceff1; padding: 2px 6px; border-radius: 4px; color: #1565c0; }

        .detail-section { background: white; margin: 20px auto; max-width: 1200px; padding: 30px; border-radius: 12px; box-shadow: 0 2px 8px rgba(0,0,0,0.1); }
        .detail-section h2 { color: #667eea; margin-bottom: 20px; }
        .detail-section h3 { color: #555; margin: 25px 0 15px; border-left: 4px solid #667eea; padding-left: 10px; }
        .detail-section h4 { color: #666; margin: 15px 0 10px; }

        .type-group { margin: 20px 0; padding: 15px; background: #fafbfc; border-radius: 8px; }
        .type-group h4 { color: #444; }
        .type-group h4 code { background: #e3f2fd; color: #1565c0; padding: 3px 8px; border-radius: 4px; }

        .detail-table { width: 100%; border-collapse: collapse; margin: 10px 0; font-size: 0.9em; }
        .detail-table th { background: #667eea; color: white; padding: 10px; text-align: left; }
        .detail-table td { padding: 10px; border-bottom: 1px solid #e9ecef; }
        .detail-table tr:hover { background: #f8f9fa; }
        .detail-table .table-name { font-family: 'Courier New', monospace; color: #1565c0; }
        .detail-table .col-type { font-family: 'Courier New', monospace; color: #6a1b9a; }
        .detail-table .null-yes { color: #9e9e9e; }
        .detail-table .null-no { color: #2e7d32; font-weight: 600; }
        .detail-table .null-default { color: #bdbdbd; }
        .detail-table .comment { color: #666; font-size: 0.9em; }

        .no-ymd-details { margin: 15px 0; }
        .no-ymd-details summary { cursor: pointer; padding: 10px; background: #fff3e0; border-radius: 8px; color: #e65100; font-weight: 600; }
        .no-ymd-details summary:hover { background: #ffe0b2; }
        .no-ymd-details[open] summary { margin-bottom: 10px; }

        @media (max-width: 768px) {
            .report-header { padding: 20px; }
            .report-header h1 { font-size: 1.5em; }
            .summary-section, .detail-section { margin: 10px; padding: 20px; }
            .detail-table { font-size: 0.8em; }
        }
        """

    def run(self):
        """主入口"""
        print("=" * 60)
        print("ymd 字段类型检查工具")
        print("=" * 60)

        results = self.check_all_tables()
        if results:
            self.generate_html_report(results)

            # 控制台输出摘要
            print("\n" + "=" * 60)
            print("检查完成！")
            print("=" * 60)

            has_ymd = [r for r in results if r['has_ymd']]
            type_stats = {}
            for r in has_ymd:
                t = r['data_type']
                type_stats[t] = type_stats.get(t, 0) + 1

            print("\nymd 字段类型分布:")
            for t, count in sorted(type_stats.items(), key=lambda x: -x[1]):
                print(f"  {t}: {count} 张表")

            print(f"\n无 ymd 字段: {len(results) - len(has_ymd)} 张表")
            print(f"\n详细报告: {self.output_file}")
        else:
            print("❌ 未获取到任何数据")


def main():
    try:
        checker = YmdTypeChecker()
        checker.run()
    except Exception as e:
        print(f"\n❌ 程序运行失败: {str(e)}")


if __name__ == "__main__":
    main()
