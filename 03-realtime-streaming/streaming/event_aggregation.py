"""
Spark Structured Streaming Job for Event Aggregation

Aggregates web events in real-time windows and computes metrics.
Supports tumbling, sliding, and session windows.
"""
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, window, count, sum as _sum, avg, max as _max,
    min as _min, approx_count_distinct, current_timestamp,
    from_json, to_json, struct, explode, array, lit, when
)
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType,
    LongType, TimestampType, BooleanType, ArrayType
)
import logging

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


class EventAggregationJob:
    """Spark Structured Streaming job for aggregating events"""

    def __init__(
        self,
        bootstrap_servers: str = 'localhost:9092',
        input_topic: str = 'web_events',
        output_mode: str = 'complete',  # 'complete', 'append', 'update'
        checkpoint_location: str = '/tmp/checkpoint/aggregation'
    ):
        self.bootstrap_servers = bootstrap_servers
        self.input_topic = input_topic
        self.output_mode = output_mode
        self.checkpoint_location = checkpoint_location

        # Event schema
        self.event_schema = StructType([
            StructField('event_id', StringType(), False),
            StructField('event_type', StringType(), False),
            StructField('user_id', StringType(), False),
            StructField('session_id', StringType(), True),
            StructField('timestamp', StringType(), False),
            StructField('device', StringType(), True),
            StructField('browser', StringType(), True),
            StructField('country', StringType(), True),
            StructField('referrer', StringType(), True),
            StructField('page', StringType(), True),
            StructField('time_on_page', LongType(), True),
            StructField('element', StringType(), True),
            StructField('product_id', StringType(), True),
            StructField('product_name', StringType(), True),
            StructField('category', StringType(), True),
            StructField('price', DoubleType(), True),
            StructField('quantity', LongType(), True),
            StructField('cart_items', ArrayType(StructType([
                StructField('product_id', StringType()),
                StructField('product_name', StringType()),
                StructField('quantity', LongType()),
                StructField('price', DoubleType()),
                StructField('item_total', DoubleType())
            ])), True),
            StructField('total_amount', DoubleType(), True),
            StructField('item_count', LongType(), True),
            StructField('payment_method', StringType(), True),
            StructField('shipping_method', StringType(), True),
        ])

        self.spark = None

    def create_spark_session(self) -> SparkSession:
        """Create and configure Spark session"""
        self.spark = SparkSession.builder \
            .appName('EventAggregation') \
            .config('spark.sql.shuffle.partitions', '200') \
            .config('spark.streaming.backpressure.enabled', 'true') \
            .config('spark.sql.streaming.schemaInference', 'true') \
            .getOrCreate()

        self.spark.sparkContext.setLogLevel('WARN')
        logger.info("Spark session created")

        return self.spark

    def read_stream(self):
        """Read events from Kafka"""
        df = self.spark.readStream \
            .format('kafka') \
            .option('kafka.bootstrap.servers', self.bootstrap_servers) \
            .option('subscribe', self.input_topic) \
            .option('startingOffsets', 'latest') \
            .load()

        # Parse JSON and extract timestamp
        df = df.select(
            from_json(col('value').cast('string'), self.event_schema).alias('data')
        ).select('data.*')

        df = df.withColumn(
            'event_timestamp',
            to_timestamp('timestamp', "yyyy-MM-dd'T'HH:mm:ss.SSSSSS'Z'")
        )

        # Add watermark for handling late data
        df = df.withWatermark('event_timestamp', '10 minutes')

        return df

    def aggregate_by_event_type(self, df):
        """Aggregate events by type in tumbling windows"""
        event_counts = df.groupBy(
            window(col('event_timestamp'), '1 minutes'),
            col('event_type')
        ).agg(
            count('*').alias('event_count'),
            approx_count_distinct('user_id').alias('unique_users'),
            approx_count_distinct('session_id').alias('unique_sessions')
        )

        return event_counts

    def aggregate_by_page(self, df):
        """Aggregate page views by page"""
        page_views = df.filter(col('event_type') == 'page_view') \
            .groupBy(
                window(col('event_timestamp'), '5 minutes'),
                col('page')
            ).agg(
                count('*').alias('page_views'),
                approx_count_distinct('user_id').alias('unique_visitors'),
                avg('time_on_page').alias('avg_time_on_page')
            )

        return page_views

    def aggregate_revenue(self, df):
        """Aggregate purchase events for revenue metrics"""
        revenue = df.filter(col('event_type') == 'purchase') \
            .groupBy(
                window(col('event_timestamp'), '1 minute')
            ).agg(
                count('*').alias('total_orders'),
                _sum('total_amount').alias('total_revenue'),
                avg('total_amount').alias('avg_order_value'),
                _sum('item_count').alias('total_items')
            )

        return revenue

    def aggregate_by_user(self, df):
        """Aggregate events per user in sliding windows"""
        user_activity = df.groupBy(
            window(col('event_timestamp'), '10 minutes', '5 minutes'),
            col('user_id')
        ).agg(
            count('*').alias('total_events'),
            approx_count_distinct('event_type').alias('unique_event_types'),
            _max('event_timestamp').alias('last_activity')
        )

        return user_activity

    def aggregate_by_country(self, df):
        """Aggregate events by country"""
        country_metrics = df.groupBy(
            window(col('event_timestamp'), '5 minutes'),
            col('country')
        ).agg(
            count('*').alias('total_events'),
            approx_count_distinct('user_id').alias('unique_users')
        )

        return country_metrics

    def funnel_analysis(self, df):
        """Calculate conversion funnel metrics"""
        # Count users at each funnel stage
        funnel = df.groupBy(
            window(col('event_timestamp'), '1 minute')
        ).agg(
            approx_count_distinct(
                when(col('event_type') == 'page_view', col('user_id'))
            ).alias('page_views'),
            approx_count_distinct(
                when(col('event_type') == 'add_to_cart', col('user_id'))
            ).alias('add_to_cart'),
            approx_count_distinct(
                when(col('event_type') == 'purchase', col('user_id'))
            ).alias('purchases')
        )

        # Calculate conversion rates
        funnel = funnel.withColumn(
            'cart_view_rate',
            col('add_to_cart') / col('page_views')
        ).withColumn(
            'purchase_cart_rate',
            col('purchases') / col('add_to_cart')
        ).withColumn(
            'purchase_view_rate',
            col('purchases') / col('page_views')
        )

        return funnel

    def write_to_console(self, df, output_name: str):
        """Write stream to console"""
        query = df.writeStream \
            .outputMode(self.output_mode) \
            .format('console') \
            .option('truncate', 'false') \
            .option('checkpointLocation', f'{self.checkpoint_location}/{output_name}') \
            .start()

        logger.info(f"Started {output_name} stream to console")
        return query

    def write_to_kafka(self, df, output_topic: str):
        """Write aggregated results to Kafka"""
        df = df.select(
            to_json(struct('*')).alias('value')
        )

        query = df.writeStream \
            .outputMode('update') \
            .format('kafka') \
            .option('kafka.bootstrap.servers', self.bootstrap_servers) \
            .option('topic', output_topic) \
            .option('checkpointLocation', f'{self.checkpoint_location}/kafka/{output_topic}') \
            .start()

        logger.info(f"Started stream to Kafka topic: {output_topic}")
        return query

    def write_to_memory(self, df, view_name: str):
        """Write stream to memory for interactive queries"""
        query = df.writeStream \
            .outputMode(self.output_mode) \
            .format('memory') \
            .queryName(view_name) \
            .option('checkpointLocation', f'{self.checkpoint_location}/memory/{view_name}') \
            .start()

        logger.info(f"Started {view_name} stream to memory")
        return query

    def run(self, sinks: list = None):
        """Run the aggregation job with multiple sinks"""
        if self.spark is None:
            self.create_spark_session()

        df = self.read_stream()

        queries = []

        if sinks is None:
            sinks = ['console']

        # Event type aggregation
        event_agg = self.aggregate_by_event_type(df)
        for sink in sinks:
            if sink == 'console':
                queries.append(self.write_to_console(event_agg, 'event_type'))
            elif sink == 'memory':
                queries.append(self.write_to_memory(event_agg, 'event_type_agg'))

        # Revenue aggregation
        revenue_agg = self.aggregate_revenue(df)
        for sink in sinks:
            if sink == 'console':
                queries.append(self.write_to_console(revenue_agg, 'revenue'))
            elif sink == 'memory':
                queries.append(self.write_to_memory(revenue_agg, 'revenue_agg'))

        # Funnel analysis
        funnel = self.funnel_analysis(df)
        for sink in sinks:
            if sink == 'console':
                queries.append(self.write_to_console(funnel, 'funnel'))

        # Country aggregation (memory only - too much for console)
        country_agg = self.aggregate_by_country(df)
        if 'memory' in sinks:
            queries.append(self.write_to_memory(country_agg, 'country_agg'))

        logger.info(f"Started {len(queries)} streaming queries")

        return queries

    def wait_for_termination(self, timeout: int = None):
        """Wait for streams to finish"""
        if self.spark:
            self.spark.streams.awaitAnyTermination(timeout)


def main():
    """Main entry point"""
    import argparse

    parser = argparse.ArgumentParser(description='Spark Event Aggregation Job')
    parser.add_argument('--bootstrap-servers', default='localhost:9092',
                       help='Kafka bootstrap servers')
    parser.add_argument('--input-topic', default='web_events',
                       help='Input Kafka topic')
    parser.add_argument('--output-mode', default='complete',
                       choices=['complete', 'append', 'update'],
                       help='Output mode')
    parser.add_argument('--checkpoint', default='/tmp/checkpoint/aggregation',
                       help='Checkpoint location')
    parser.add_argument('--sinks', nargs='+', default=['console'],
                       choices=['console', 'memory', 'kafka'],
                       help='Output sinks')

    args = parser.parse_args()

    job = EventAggregationJob(
        bootstrap_servers=args.bootstrap_servers,
        input_topic=args.input_topic,
        output_mode=args.output_mode,
        checkpoint_location=args.checkpoint
    )

    queries = job.run(sinks=args.sinks)
    job.wait_for_termination()


if __name__ == '__main__':
    main()
