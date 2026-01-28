"""
Spark Structured Streaming Job for Real-time Anomaly Detection

Detects anomalies in streaming data using statistical methods.
Supports multiple detection algorithms and alerting.
"""
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, window, count, avg, stddev, when, lit, abs as _abs,
    struct, to_json, current_timestamp, broadcast
)
from pyspark.sql.types import StructType, StructField, StringType
from pyspark.sql.window import Window
import logging

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


class AnomalyDetectionJob:
    """Detects anomalies in streaming data"""

    def __init__(
        self,
        bootstrap_servers: str = 'localhost:9092',
        input_topic: str = 'transactions',
        alert_topic: str = 'alerts',
        checkpoint_location: str = '/tmp/checkpoint/anomaly'
    ):
        self.bootstrap_servers = bootstrap_servers
        self.input_topic = input_topic
        self.alert_topic = alert_topic
        self.checkpoint_location = checkpoint_location
        self.spark = None

    def create_spark_session(self) -> SparkSession:
        """Create Spark session"""
        self.spark = SparkSession.builder \
            .appName('AnomalyDetection') \
            .config('spark.sql.shuffle.partitions', '100') \
            .getOrCreate()

        self.spark.sparkContext.setLogLevel('WARN')
        return self.spark

    def read_stream(self):
        """Read transactions from Kafka"""
        df = self.spark.readStream \
            .format('kafka') \
            .option('kafka.bootstrap.servers', self.bootstrap_servers) \
            .option('subscribe', self.input_topic) \
            .option('startingOffsets', 'latest') \
            .load()

        # Parse JSON (simplified - would use proper schema in production)
        from pyspark.sql.functions import from_json, get_json_object

        df = df.select(
            get_json_object(col('value').cast('string'), '$.transaction_id').alias('transaction_id'),
            get_json_object(col('value').cast('string'), '$.user_id').alias('user_id'),
            get_json_object(col('value').cast('string'), '$.amount').cast('double').alias('amount'),
            get_json_object(col('value').cast('string'), '$.currency').alias('currency'),
            get_json_object(col('value').cast('string'), '$.timestamp').alias('timestamp'),
            get_json_object(col('value').cast('string'), '$.status').alias('status'),
            get_json_object(col('value').cast('string'), '$.merchant').alias('merchant'),
            get_json_object(col('value').cast('string'), '$.category').alias('category'),
        )

        return df

    def detect_amount_anomalies(self, df):
        """
        Detect amount anomalies using Z-score method

        Anomaly if |amount - mean| > threshold * stddev
        """
        # Calculate rolling statistics
        window_stats = df.groupBy(
            window(current_timestamp(), '5 minutes', '1 minute')
        ).agg(
            avg('amount').alias('avg_amount'),
            stddev('amount').alias('stddev_amount')
        )

        # Join stats back to transactions
        # In production, would use a more efficient approach
        anomalies = df.filter(col('amount') > 0) \
            .crossJoin(window_stats) \
            .withColumn('z_score',
                _abs(col('amount') - col('avg_amount')) /
                when(col('stddev_amount') > 0, col('stddev_amount')).otherwise(lit(1))
            ) \
            .filter(col('z_score') > 3) \
            .select(
                col('transaction_id'),
                col('amount'),
                col('avg_amount'),
                col('stddev_amount'),
                col('z_score'),
                lit('amount_anomaly').alias('anomaly_type'),
                lit('HIGH').alias('severity')
            )

        return anomalies

    def detect_frequency_anomalies(self, df):
        """Detect unusual transaction frequency per user"""
        user_counts = df.groupBy(
            window(current_timestamp(), '10 minutes', '1 minute'),
            'user_id'
        ).agg(
            count('*').alias('transaction_count')
        )

        # Flag users with > 10 transactions in 10 minutes
        freq_anomalies = user_counts.filter(
            col('transaction_count') > 10
        ).withColumn(
            'anomaly_type', lit('frequency_anomaly')
        ).withColumn(
            'severity',
            when(col('transaction_count') > 20, 'CRITICAL')
            .when(col('transaction_count') > 15, 'HIGH')
            .otherwise('MEDIUM')
        )

        return freq_anomalies

    def detect_velocity_anomalies(self, df):
        """Detect rapid spending (velocity) anomalies"""
        user_spending = df.groupBy(
            window(current_timestamp(), '5 minutes', '1 minute'),
            'user_id'
        ).agg(
            count('*').alias('tx_count'),
            avg('amount').alias('avg_amount'),
            _sum('amount').alias('total_amount')
        )

        # Flag rapid high-value spending
        velocity_anomalies = user_spending.filter(
            (col('tx_count') >= 3) & (col('total_amount') > 5000)
        ).withColumn(
            'anomaly_type', lit('velocity_anomaly')
        ).withColumn(
            'severity',
            when(col('total_amount') > 10000, 'CRITICAL')
            .otherwise('HIGH')
        )

        return velocity_anomalies

    def detect_merchant_anomalies(self, df):
        """Detect anomalies by merchant"""
        merchant_stats = df.groupBy(
            window(current_timestamp(), '10 minutes'),
            'merchant'
        ).agg(
            count('*').alias('transaction_count'),
            avg('amount').alias('avg_amount')
        )

        # Flag unusually high merchant activity
        merchant_anomalies = merchant_stats.filter(
            col('transaction_count') > 100
        ).withColumn(
            'anomaly_type', lit('merchant_anomaly')
        ).withColumn(
            'severity', lit('MEDIUM')
        )

        return merchant_anomalies

    def create_alerts(self, anomalies_df):
        """Format anomalies as alerts"""
        alerts = anomalies_df.select(
            struct(
                current_timestamp().alias('alert_timestamp'),
                col('anomaly_type'),
                col('severity'),
                col('transaction_id'),
                col('user_id'),
                col('amount'),
                to_json(struct('*')).alias('details')
            ).alias('value')
        )

        return alerts.select(to_json('value').alias('value'))

    def write_alerts(self, alerts_df):
        """Write alerts to Kafka"""
        query = alerts_df.writeStream \
            .outputMode('append') \
            .format('kafka') \
            .option('kafka.bootstrap.servers', self.bootstrap_servers) \
            .option('topic', self.alert_topic) \
            .option('checkpointLocation', f'{self.checkpoint_location}/alerts') \
            .start()

        logger.info("Started alerts stream to Kafka")
        return query

    def write_to_console(self, df, name: str):
        """Write anomalies to console"""
        query = df.writeStream \
            .outputMode('append') \
            .format('console') \
            .option('truncate', 'false') \
            .option('checkpointLocation', f'{self.checkpoint_location}/console/{name}') \
            .start()

        logger.info(f"Started {name} anomaly stream to console")
        return query

    def run(self):
        """Run anomaly detection job"""
        if self.spark is None:
            self.create_spark_session()

        df = self.read_stream()

        queries = []

        # Detect different types of anomalies
        amount_anomalies = self.detect_amount_anomalies(df)
        queries.append(self.write_to_console(amount_anomalies, 'amount'))

        frequency_anomalies = self.detect_frequency_anomalies(df)
        queries.append(self.write_to_console(frequency_anomalies, 'frequency'))

        velocity_anomalies = self.detect_velocity_anomalies(df)
        queries.append(self.write_to_console(velocity_anomalies, 'velocity'))

        # Union all anomalies for alert stream
        all_anomalies = amount_anomalies.union(frequency_anomalies).union(velocity_anomalies)
        alerts = self.create_alerts(all_anomalies)
        queries.append(self.write_alerts(alerts))

        logger.info(f"Started {len(queries)} anomaly detection queries")
        return queries

    def wait_for_termination(self):
        """Wait for streams to finish"""
        if self.spark:
            self.spark.streams.awaitAnyTermination()


class IoTAnomalyDetection:
    """Anomaly detection for IoT sensor data"""

    def __init__(self, bootstrap_servers: str = 'localhost:9092',
                 input_topic: str = 'iot_sensors'):
        self.bootstrap_servers = bootstrap_servers
        self.input_topic = input_topic
        self.spark = None

    def create_spark_session(self):
        self.spark = SparkSession.builder \
            .appName('IoTAnomalyDetection') \
            .getOrCreate()
        return self.spark

    def detect_sensor_anomalies(self):
        """Detect sensor reading anomalies"""
        df = self.spark.readStream \
            .format('kafka') \
            .option('kafka.bootstrap.servers', self.bootstrap_servers) \
            .option('subscribe', self.input_topic) \
            .load()

        # Parse and filter for alerts from sensors
        from pyspark.sql.functions import get_json_object

        df = df.select(
            get_json_object(col('value').cast('string'), '$.sensor_id').alias('sensor_id'),
            get_json_object(col('value').cast('string'), '$.temperature').cast('double').alias('temperature'),
            get_json_object(col('value').cast('string'), '$.humidity').cast('double').alias('humidity'),
            get_json_object(col('value').cast('string'), '$.battery').cast('double').alias('battery'),
            get_json_object(col('value').cast('string'), '$.alert').cast('boolean').alias('sensor_alert'),
            get_json_object(col('value').cast('string'), '$.status').alias('status')
        )

        # Process sensor alerts
        alerts = df.filter(
            (col('sensor_alert') == True) |
            (col('temperature') > 35) |
            (col('temperature') < 10) |
            (col('battery') < 20)
        ).withColumn(
            'alert_type',
            when(col('temperature') > 30, 'high_temperature')
            .when(col('temperature') < 15, 'low_temperature')
            .when(col('battery') < 20, 'low_battery')
            .otherwise('sensor_alert')
        )

        query = alerts.writeStream \
            .outputMode('append') \
            .format('console') \
            .option('truncate', 'false') \
            .start()

        return query


def main():
    """Main entry point"""
    import argparse

    parser = argparse.ArgumentParser(description='Spark Anomaly Detection Job')
    parser.add_argument('--type', choices=['transaction', 'iot'],
                       default='transaction', help='Detection type')
    parser.add_argument('--bootstrap-servers', default='localhost:9092')
    parser.add_argument('--input-topic', default='transactions')
    parser.add_argument('--alert-topic', default='alerts')
    parser.add_argument('--checkpoint', default='/tmp/checkpoint/anomaly')

    args = parser.parse_args()

    if args.type == 'transaction':
        job = AnomalyDetectionJob(
            bootstrap_servers=args.bootstrap_servers,
            input_topic=args.input_topic,
            alert_topic=args.alert_topic,
            checkpoint_location=args.checkpoint
        )
        queries = job.run()
        job.wait_for_termination()

    elif args.type == 'iot':
        job = IoTAnomalyDetection(
            bootstrap_servers=args.bootstrap_servers,
            input_topic=args.input_topic
        )
        job.create_spark_session()
        query = job.detect_sensor_anomalies()
        query.awaitTermination()


if __name__ == '__main__':
    main()
