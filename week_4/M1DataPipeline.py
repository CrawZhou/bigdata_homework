#!/usr/bin/env python3
"""
M1DataPipeline - 亿级数据处理管道
基于 Polars 的大规模数据处理流水线，包含数据读取、清洗、去重、会话识别、漏斗分析等功能。

作者：AI重构助手
创建时间：2026-03-31

主要功能：
1. Extract: 数据读取与探查
2. Transform: 数据清洗、去重、会话识别、异常检测
3. Load: 数据导出与报告生成
"""

import polars as pl
import duckdb
import pandas as pd
import glob
import os
import shutil
import hashlib
import time
import logging
from typing import Dict, List, Optional, Union
from pathlib import Path

# 配置日志
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler('m1_pipeline.log', encoding='utf-8'),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger(__name__)


class M1DataPipeline:
    """M1数据处理管道 - 标准的ETL流程"""

    def __init__(self, config: Optional[Dict] = None):
        """
        初始化管道

        Args:
            config: 配置字典，包含各种参数
        """
        self.config = config or self._get_default_config()
        self.raw_data = None
        self.cleaned_data = None
        self.session_data = None
        self.funnel_data = None
        self.report_data = {}
        self.transform_step_times = {}  # 记录各步骤耗时

        logger.info("🚀 M1DataPipeline 初始化完成")
        logger.info(f"配置参数: {self.config}")

    def _get_default_config(self) -> Dict:
        """获取默认配置"""
        return {
            # 数据源配置 - 使用 week_3 的最终清洗数据
            'input_file': r'D:\VScode python\bigdata\week_3\m1_final_clean.parquet',
            'parquet_dir': None,
            'output_dir': 'output',

            # 清洗配置
            'filter_1970': True,  # 过滤1970年数据
            'min_behavior_types': ['pv', 'cart', 'fav', 'buy'],  # 有效行为类型

            # 去重配置
            'dedup_subset': ['user_id', 'item_id', 'behavior_type', 'timestamp'],
            'dedup_keep': 'first',

            # 会话配置
            'session_timeout': 1800,  # 30分钟（秒）

            # 异常检测配置
            'click_time_window': 60,  # 1分钟
            'click_limit': 30,  # 1分钟内≥30次 → 爬虫嫌疑

            # 输出配置
            'final_output': 'm1_final_data.parquet',
            'compression': 'snappy',
            'partition_by': 'behavior_type'
        }

    def extract(self) -> None:
        """
        Extract阶段：数据读取与探查
        """
        logger.info("=" * 60)
        logger.info("📥 开始 Extract 阶段：数据读取与探查")
        start_time = time.time()

        try:
            # 探查原始数据
            logger.info("🔍 探查原始数据...")
            self._explore_raw_data()

            # 读取数据
            if self.config['input_file'] and os.path.exists(self.config['input_file']):
                logger.info(f"📖 从Parquet读取数据: {self.config['input_file']}")
                self._read_from_single_parquet()
            elif self.config['parquet_dir'] and os.path.exists(self.config['parquet_dir']):
                logger.info(f"📖 从Parquet分区读取数据: {self.config['parquet_dir']}")
                self._read_from_parquet()
            else:
                raise FileNotFoundError(f"未找到数据源: {self.config['input_file']} 或 {self.config['parquet_dir']}")

            # 统计基本信息
            self._extract_basic_stats()

            logger.info(f"✅ Extract 阶段完成，耗时: {time.time() - start_time:.2f} 秒")

        except Exception as e:
            logger.error(f"❌ Extract 阶段失败: {str(e)}")
            raise

    def _explore_raw_data(self) -> None:
        """探查原始数据质量"""
        logger.info("📊 数据质量探查...")

        if os.path.exists(self.config['input_file']):
            # 使用Polars探查Parquet文件
            try:
                # 读取parquet文件的一部分数据进行探查
                df_sample = pl.read_parquet(self.config['input_file'], n_rows=10000)  # 只读取前10000行进行探查
                
                # 计算统计数据
                user_id_abnormal_count = df_sample.select(
                    pl.when(
                        (pl.col("user_id").is_null()) | 
                        (pl.col("user_id") == '') | 
                        (~pl.col("user_id").cast(pl.Utf8).str.contains(r'^[0-9]+$'))
                    ).then(1).otherwise(0)
                ).sum().item()
                
                behavior_type_null_count = df_sample.select(
                    pl.when(
                        (pl.col("behavior_type").is_null()) | 
                        (pl.col("behavior_type") == '')
                    ).then(1).otherwise(0)
                ).sum().item()
                
                total_rows_result = len(df_sample)
                min_timestamp = df_sample.select(pl.col("timestamp").min()).item()
                max_timestamp = df_sample.select(pl.col("timestamp").max()).item()
                
                logger.info("数据质量探查结果:")
                logger.info(f"  user_id异常值数量: {user_id_abnormal_count}")
                logger.info(f"  behavior_type缺失值数量: {behavior_type_null_count}")
                logger.info(f"  样本总行数: {total_rows_result:,}")
                logger.info(f"  时间戳范围: {min_timestamp} 到 {max_timestamp}")
            except Exception as e:
                logger.warning(f"数据探查失败: {str(e)}")
        else:
            logger.warning(f"输入文件不存在: {self.config['input_file']}")

    def _read_from_csv(self) -> None:
        """从CSV读取数据"""
        try:
            # 使用Polars惰性读取
            self.raw_data = pl.scan_csv(
                self.config['input_file'],
                columns={
                    'user_id': 'VARCHAR',
                    'item_id': 'INTEGER',
                    'category_id': 'INTEGER',
                    'behavior_type': 'VARCHAR',
                    'timestamp': 'INTEGER'
                },
                has_header=False
            )
            logger.info(f"✅ 成功读取CSV，总行数预览: {self.raw_data.select(pl.len()).collect().item():,}")
        except Exception as e:
            logger.error(f"❌ CSV读取失败: {str(e)}")
            raise

    def _read_from_single_parquet(self) -> None:
        """从单个Parquet文件读取数据"""
        try:
            self.raw_data = pl.scan_parquet(self.config['input_file'])
            logger.info(f"✅ 成功读取单个Parquet文件: {self.config['input_file']}")

            # 获取基本信息
            row_count = self.raw_data.select(pl.len()).collect().item()
            logger.info(f"📊 数据总行数: {row_count:,}")

            # 检查列名
            columns = self.raw_data.columns
            logger.info(f"📋 数据列名: {columns}")

        except Exception as e:
            logger.error(f"❌ 单个Parquet文件读取失败: {str(e)}")
            raise

    def _read_from_parquet(self) -> None:
        """从Parquet分区读取数据"""
        try:
            parquet_files = glob.glob(os.path.join(
                self.config['parquet_dir'],
                f"behavior_type=*{os.sep}*.parquet"
            ))

            if not parquet_files:
                raise FileNotFoundError(f"未找到Parquet文件: {self.config['parquet_dir']}")

            lf_list = []
            for fp in parquet_files:
                # 从路径提取behavior_type
                bt = fp.split("behavior_type=")[1].split(os.sep)[0]

                # 读取并添加分区字段
                lf = pl.scan_parquet(fp).select("user_id", "item_id", "behavior_type", "timestamp")
                lf = lf.with_columns(pl.lit(bt).alias("behavior_type"))
                lf_list.append(lf)

            # 合并所有数据
            self.raw_data = pl.concat(lf_list)
            logger.info(f"✅ 成功读取Parquet分区，共{len(parquet_files)}个文件")

        except Exception as e:
            logger.error(f"❌ Parquet读取失败: {str(e)}")
            raise

    def _extract_basic_stats(self) -> None:
        """提取基本统计信息"""
        if self.raw_data is None:
            return

        try:
            # 统计独立用户数
            uv_count = self.raw_data.select(pl.col("user_id").n_unique()).collect().item()
            logger.info(f"👥 独立用户数 (UV): {uv_count:,}")

            # 统计总行为数
            total_actions = self.raw_data.select(pl.len()).collect().item()
            logger.info(f"📊 总行为数: {total_actions:,}")

            # 行为类型分布
            behavior_stats = self.raw_data.group_by("behavior_type").agg(
                pl.len().alias("count")
            ).sort("count", descending=True).collect()

            logger.info("📈 行为类型分布:")
            for row in behavior_stats.iter_rows(named=True):
                logger.info(f"  {row['behavior_type']}: {row['count']:,}")

            # 存储统计信息
            self.report_data['basic_stats'] = {
                'uv_count': uv_count,
                'total_actions': total_actions,
                'behavior_dist': behavior_stats.to_dict(as_series=False)
            }

        except Exception as e:
            logger.error(f"❌ 基本统计失败: {str(e)}")

    def transform(self) -> None:
        """
        Transform阶段：数据清洗、去重、会话识别、异常检测
        """
        logger.info("=" * 60)
        logger.info("🔄 开始 Transform 阶段：数据转换")
        start_time = time.time()

        try:
            # 1. 数据清洗
            logger.info("🧹 步骤1: 数据清洗...")
            step_start_time = time.time()
            self._clean_data()
            self.transform_step_times['数据清洗'] = time.time() - step_start_time

            # 2. 精密去重
            logger.info("🎯 步骤2: 精密去重...")
            step_start_time = time.time()
            self._deduplicate_data()
            self.transform_step_times['精密去重'] = time.time() - step_start_time

            # 3. 会话识别
            logger.info("👥 步骤3: 会话识别...")
            step_start_time = time.time()
            self._identify_sessions()
            self.transform_step_times['会话识别'] = time.time() - step_start_time

            # 4. 异常检测
            logger.info("🚨 步骤4: 异常检测...")
            step_start_time = time.time()
            self._detect_anomalies()
            self.transform_step_times['异常检测'] = time.time() - step_start_time

            # 5. 漏斗分析
            logger.info("📊 步骤5: 漏斗分析...")
            step_start_time = time.time()
            self._analyze_funnel()
            self.transform_step_times['漏斗分析'] = time.time() - step_start_time

            total_time = time.time() - start_time
            logger.info(f"✅ Transform 阶段完成，总耗时: {total_time:.2f} 秒")
            logger.info(f"📊 各步骤耗时详情: {self.transform_step_times}")

        except Exception as e:
            logger.error(f"❌ Transform 阶段失败: {str(e)}")
            raise

    def _clean_data(self) -> None:
        """数据清洗"""
        if self.raw_data is None:
            raise ValueError("raw_data 为空，请先执行 extract()")

        # 过滤1970年的数据
        if self.config['filter_1970']:
            self.cleaned_data = self.raw_data.filter(
                pl.col("timestamp").is_not_null() &
                (pl.col("timestamp") != 0)
            )
            logger.info("已过滤1970年异常数据")

        # 过滤无效行为类型
        valid_behaviors = self.config['min_behavior_types']
        self.cleaned_data = self.cleaned_data.filter(
            pl.col("behavior_type").is_in(valid_behaviors)
        )

        # 过滤空值
        self.cleaned_data = self.cleaned_data.drop_nulls()

        # 记录清洗后行数 - 只在需要时才collect
        cleaned_count = self.cleaned_data.select(pl.len()).collect().item()
        original_count = self.raw_data.select(pl.len()).collect().item()
        logger.info(f"数据清洗完成: {original_count:,} → {cleaned_count:,} (保留率: {cleaned_count/original_count*100:.2f}%)")

    def _deduplicate_data(self) -> None:
        """精密去重 - 内存优化版本"""
        if self.cleaned_data is None:
            raise ValueError("cleaned_data 为空，请先执行 _clean_data()")

        logger.info("开始精密去重（内存优化模式）...")

        before_count = self.cleaned_data.select(pl.len()).collect().item()
        logger.info(f"去重前数据量: {before_count:,}")

        # 获取去重字段列表
        dedup_subset = self.config['dedup_subset']
        dedup_keep = self.config['dedup_keep']

        # 使用Polars的unique方法进行去重，利用谓词下推优化
        # 注意：这里仍然需要一次性去重，但我们可以优化策略
        try:
            # 使用lazy操作，确保谓词下推被应用
            self.cleaned_data = self.cleaned_data.unique(
                subset=dedup_subset,
                keep=dedup_keep
            )

            after_count = self.cleaned_data.select(pl.len()).collect().item()
            removed_count = before_count - after_count

            logger.info(f"精密去重完成: {before_count:,} → {after_count:,}")
            logger.info(f"删除重复行: {removed_count:,} (重复率: {removed_count/before_count*100:.4f}%)")

            # 更新报告
            self.report_data['dedup_stats'] = {
                'before_count': before_count,
                'after_count': after_count,
                'removed_count': removed_count,
                'dup_rate': removed_count / before_count if before_count > 0 else 0
            }
        except Exception as e:
            logger.warning(f"去重过程中出现问题: {str(e)}")
            raise

    def _identify_sessions(self) -> None:
        """会话识别 - 优化内存版本，不依赖PyArrow"""
        if self.cleaned_data is None:
            raise ValueError("cleaned_data 为空，请先执行 _deduplicate_data()")

        logger.info("开始会话识别（优化内存模式）...")

        # 使用Polars原生方法进行会话识别
        # 首先对数据按用户和时间排序
        df_sorted = self.cleaned_data.sort(["user_id", "timestamp"])

        # 计算与上一行的时间差
        df_with_features = df_sorted.with_columns([
            # 计算与前一行的时间差
            (pl.col("timestamp") - pl.col("timestamp").shift(1).over("user_id")).alias("time_diff"),
            # 当用户改变或时间差超过阈值时，标记为新会话
            pl.when(
                (pl.col("user_id") != pl.col("user_id").shift(1)) |
                (pl.col("timestamp") - pl.col("timestamp").shift(1).over("user_id") > self.config['session_timeout'])
            ).then(1).otherwise(0).alias("new_session_flag")
        ])

        # 使用cumsum计算会话ID
        df_with_session = df_with_features.with_columns([
            pl.col("new_session_flag").cum_sum().over("user_id").alias("session_id")
        ])

        # 更新数据
        self.session_data = df_with_session.select(["user_id", "timestamp", "session_id"])
        
        # 统计会话信息
        total_sessions = self.session_data.select(pl.col("session_id").n_unique()).collect().item()
        total_rows = self.session_data.select(pl.len()).collect().item()
        avg_session_length = total_rows / total_sessions if total_sessions > 0 else 0

        logger.info(f"会话识别完成: {total_sessions:,} 个会话")
        logger.info(f"平均会话长度: {avg_session_length:.2f} 行")

        # 更新报告
        self.report_data['session_stats'] = {
            'total_sessions': total_sessions,
            'total_rows': total_rows,
            'avg_session_length': avg_session_length
        }

    def _detect_anomalies(self) -> None:
        """异常检测 - 优化版本"""
        if self.cleaned_data is None:
            raise ValueError("cleaned_data 为空，请先执行 _deduplicate_data()")

        logger.info("开始异常检测...")

        # 按用户和时间窗口统计点击次数
        # 使用lazy操作链，充分利用谓词下推
        suspicious_users = (
            self.cleaned_data
            .with_columns((pl.col("timestamp") // self.config['click_time_window']).alias("time_window"))
            .group_by("user_id", "time_window")
            .agg(pl.len().alias("click_count"))
            .filter(pl.col("click_count") >= self.config['click_limit'])
            .select("user_id")
            .unique()
        )

        # 收集结果
        suspicious_users_result = suspicious_users.collect()
        suspicious_count = len(suspicious_users_result)
        
        # 统计异常信息
        total_users_result = self.cleaned_data.select(pl.col("user_id").n_unique()).collect()
        total_users = total_users_result.item()
        
        total_actions_result = self.cleaned_data.select(pl.len()).collect()
        total_actions = total_actions_result.item()

        # 计算异常贡献的流量
        if suspicious_count > 0:
            suspicious_actions_result = (
                self.cleaned_data
                .join(suspicious_users, on="user_id", how="inner")
                .select(pl.len())
                .collect()
            )
            suspicious_actions = suspicious_actions_result.item()
        else:
            suspicious_actions = 0

        suspicious_rate = suspicious_actions / total_actions * 100 if total_actions > 0 else 0

        logger.info(f"异常检测完成: 发现 {suspicious_count:,} 个可疑账号")
        logger.info(f"异常流量占比: {suspicious_rate:.2f}%")

        # 更新报告
        self.report_data['anomaly_stats'] = {
            'suspicious_users': suspicious_count,
            'suspicious_actions': suspicious_actions,
            'suspicious_rate': suspicious_rate,
            'total_users': total_users
        }

    def _analyze_funnel(self) -> None:
        """漏斗分析 - 优化版本"""
        if self.cleaned_data is None:
            raise ValueError("cleaned_data 为空，请先执行 _deduplicate_data()")

        logger.info("开始漏斗分析...")

        # 去重后的用户行为数据 - 使用lazy操作
        user_behavior = self.cleaned_data.unique(["user_id", "behavior_type"])

        # 定义漏斗步骤
        pv = "pv"
        interact = ["cart", "fav"]
        buy = "buy"

        # 计算各步骤用户数 - 优化查询链
        pv_users_df = user_behavior.filter(pl.col("behavior_type") == pv).select("user_id")
        interact_users_df = user_behavior.filter(pl.col("behavior_type").is_in(interact)).select("user_id")
        buy_users_df = user_behavior.filter(pl.col("behavior_type") == buy).select("user_id")

        # 计算各步骤用户数
        step1_result = pv_users_df.select(pl.col("user_id").n_unique()).collect()
        step1 = step1_result.item()
        
        step2_result = (
            pv_users_df.join(interact_users_df, on="user_id")
            .select(pl.col("user_id").n_unique())
            .collect()
        )
        step2 = step2_result.item()
        
        step3_result = (
            pv_users_df.join(interact_users_df, on="user_id")
            .join(buy_users_df, on="user_id")
            .select(pl.col("user_id").n_unique())
            .collect()
        )
        step3 = step3_result.item()

        # 计算转化率
        rate1 = step2 / step1 * 100 if step1 > 0 else 0
        rate2 = step3 / step2 * 100 if step2 > 0 else 0
        total_rate = step3 / step1 * 100 if step1 > 0 else 0

        logger.info("📊 漏斗分析结果:")
        logger.info(f"  浏览用户: {step1:,} 人")
        logger.info(f"  互动用户: {step2:,} 人 (转化率: {rate1:.2f}%)")
        logger.info(f"  购买用户: {step3:,} 人 (转化率: {rate2:.2f}%)")
        logger.info(f"  整体转化率: {total_rate:.2f}%")

        # 更新报告
        self.report_data['funnel_stats'] = {
            'pv_users': step1,
            'interact_users': step2,
            'buy_users': step3,
            'pv_to_interact_rate': rate1,
            'interact_to_buy_rate': rate2,
            'total_conversion_rate': total_rate
        }

    def load(self) -> None:
        """
        Load阶段：数据导出与报告生成
        """
        logger.info("=" * 60)
        logger.info("💾 开始 Load 阶段：数据导出与报告生成")
        start_time = time.time()

        try:
            # 创建输出目录
            os.makedirs(self.config['output_dir'], exist_ok=True)

            # 1. 导出清洗后的数据
            logger.info("📤 导出清洗后的数据...")
            self._export_cleaned_data()

            # 2. 导出会话数据
            logger.info("📤 导出会话数据...")
            self._export_session_data()

            # 3. 生成完整报告
            logger.info("📄 生成完整报告...")
            self._generate_report()

            # 4. 保存处理日志
            logger.info("💾 保存处理日志...")
            self._save_logs()

            logger.info(f"✅ Load 阶段完成，耗时: {time.time() - start_time:.2f} 秒")

        except Exception as e:
            logger.error(f"❌ Load 阶段失败: {str(e)}")
            raise

    def _export_cleaned_data(self) -> None:
        """导出清洗后的数据"""
        if self.cleaned_data is None:
            raise ValueError("cleaned_data 为空")

        # 导出为Parquet
        output_path = os.path.join(self.config['output_dir'], self.config['final_output'])
        self.cleaned_data.sink_parquet(
            output_path,
            compression=self.config['compression']
        )

        # 计算文件大小
        file_size = os.path.getsize(output_path) / 1024 / 1024  # MB
        row_count = self.cleaned_data.select(pl.len()).collect().item()

        logger.info(f"清洗数据导出完成:")
        logger.info(f"  文件路径: {output_path}")
        logger.info(f"  文件大小: {file_size:.2f} MB")
        logger.info(f"  数据行数: {row_count:,}")

        # 更新报告
        self.report_data['export_stats'] = {
            'output_path': output_path,
            'file_size_mb': file_size,
            'row_count': row_count
        }

    def _export_session_data(self) -> None:
        """导出会话数据"""
        if self.session_data is None:
            logger.warning("会话数据为空，跳过导出")
            return

        # 添加行为类型信息（如果需要）
        session_with_behavior = (
            self.session_data
            .join(
                self.cleaned_data.select(["user_id", "timestamp", "behavior_type"]).unique(),
                on=["user_id", "timestamp"],
                how="left"
            )
        )

        # 导出会话数据
        output_path = os.path.join(self.config['output_dir'], "session_data.parquet")
        session_with_behavior.sink_parquet(output_path)

        logger.info(f"会话数据导出完成: {output_path}")

    def _generate_report(self) -> None:
        """生成完整报告"""
        report_path = os.path.join(self.config['output_dir'], "pipeline_report.json")

        # 组合所有报告数据
        full_report = {
            'pipeline_info': {
                'start_time': time.strftime('%Y-%m-%d %H:%M:%S'),
                'config': self.config
            },
            'basic_stats': self.report_data.get('basic_stats', {}),
            'dedup_stats': self.report_data.get('dedup_stats', {}),
            'session_stats': self.report_data.get('session_stats', {}),
            'anomaly_stats': self.report_data.get('anomaly_stats', {}),
            'funnel_stats': self.report_data.get('funnel_stats', {}),
            'export_stats': self.report_data.get('export_stats', {})
        }

        # 保存JSON报告
        import json
        with open(report_path, 'w', encoding='utf-8') as f:
            json.dump(full_report, f, ensure_ascii=False, indent=2)

        logger.info(f"📊 完整报告已生成: {report_path}")

        # 打印摘要
        logger.info("\n" + "=" * 60)
        logger.info("🏆 M1数据管道处理摘要")
        logger.info("=" * 60)

        if 'basic_stats' in self.report_data:
            logger.info(f"原始数据: UV={self.report_data['basic_stats'].get('uv_count', 0):,}, 总行为={self.report_data['basic_stats'].get('total_actions', 0):,}")

        if 'dedup_stats' in self.report_data:
            logger.info(f"去重后: {self.report_data['dedup_stats'].get('after_count', 0):,} 行")

        if 'funnel_stats' in self.report_data:
            funnel = self.report_data['funnel_stats']
            logger.info(f"漏斗分析: PV={funnel.get('pv_users', 0):,}, 购买={funnel.get('buy_users', 0):,}, 整体转化率={funnel.get('total_conversion_rate', 0):.2f}%")

        if 'export_stats' in self.report_data:
            export = self.report_data['export_stats']
            logger.info(f"最终输出: {export.get('file_size_mb', 0):.2f} MB, {export.get('row_count', 0):,} 行")

    def _save_logs(self) -> None:
        """保存处理日志"""
        log_file = os.path.join(self.config['output_dir'], 'pipeline_processing.log')

        # 复制当前日志文件
        if os.path.exists('m1_pipeline.log'):
            shutil.copy2('m1_pipeline.log', log_file)
            logger.info(f"处理日志已保存: {log_file}")

    def run_pipeline(self) -> None:
        """
        运行完整的管道流程
        """
        logger.info("🚀 开始运行 M1DataPipeline")
        logger.info("=" * 80)

        start_time = time.time()

        try:
            # 执行ETL流程
            self.extract()
            self.transform()
            self.load()

            total_time = time.time() - start_time
            logger.info("=" * 80)
            logger.info(f"🎉 M1DataPipeline 全部完成！总耗时: {total_time:.2f} 秒")
            logger.info("=" * 80)

        except Exception as e:
            logger.error(f"❌ 管道运行失败: {str(e)}")
            raise


if __name__ == "__main__":
    # 示例使用
    pipeline = M1DataPipeline()
    pipeline.run_pipeline()