import os
from pyflink.table import EnvironmentSettings, TableEnvironment

KAFKA_BROKER = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")

def main():
    env_settings = EnvironmentSettings.in_streaming_mode()
    t_env = TableEnvironment.create(env_settings)

    # Note: Using Flink SQL.
    
    # 1. user-events Source
    t_env.execute_sql(f"""
        CREATE TABLE user_events (
            user_id STRING,
            content_id STRING,
            event_type STRING,
            dwell_time_ms INT,
            `timestamp` STRING,
            ts AS TO_TIMESTAMP(REPLACE(REPLACE(`timestamp`, 'Z', ''), 'T', ' ')),
            proc_time AS PROCTIME(),
            WATERMARK FOR ts AS ts - INTERVAL '30' SECOND
        ) WITH (
            'connector' = 'kafka',
            'topic' = 'user-events',
            'properties.bootstrap.servers' = '{KAFKA_BROKER}',
            'properties.group.id' = 'flink_group',
            'scan.startup.mode' = 'earliest-offset',
            'format' = 'json',
            'scan.watermark.idle-timeout' = '2s'
        )
    """)

    # 2. content_metadata Source
    t_env.execute_sql(f"""
        CREATE TABLE content_metadata (
            content_id STRING,
            category STRING,
            creator_id STRING,
            publish_timestamp STRING,
            ts AS TO_TIMESTAMP(REPLACE(REPLACE(publish_timestamp, 'Z', ''), 'T', ' ')),
            WATERMARK FOR ts AS ts - INTERVAL '30' SECOND
        ) WITH (
            'connector' = 'kafka',
            'topic' = 'content-metadata',
            'properties.bootstrap.servers' = '{KAFKA_BROKER}',
            'properties.group.id' = 'flink_meta_group',
            'scan.startup.mode' = 'earliest-offset',
            'format' = 'json',
            'scan.watermark.idle-timeout' = '2s'
        )
    """)

    # 3. feature-store Sink
    t_env.execute_sql(f"""
        CREATE TABLE feature_store (
            kafka_key STRING,
            entity_id STRING,
            feature_name STRING,
            feature_value STRING,
            computed_at STRING,
            PRIMARY KEY (kafka_key) NOT ENFORCED
        ) WITH (
            'connector' = 'upsert-kafka',
            'topic' = 'feature-store',
            'properties.bootstrap.servers' = '{KAFKA_BROKER}',
            'key.format' = 'raw',
            'value.format' = 'json',
            'value.fields-include' = 'EXCEPT_KEY'
        )
    """)

    stmt_set = t_env.create_statement_set()

    # click_rate
    stmt_set.add_insert_sql("""
        INSERT INTO feature_store
        SELECT 
            CONCAT(user_id, ':click_rate') as kafka_key,
            user_id as entity_id,
            'click_rate' as feature_name,
            CAST(SUM(CASE WHEN event_type = 'click' THEN 1.0 ELSE 0.0 END) / COUNT(1) AS STRING) as feature_value,
            DATE_FORMAT(TUMBLE_END(ts, INTERVAL '1' HOUR), 'yyyy-MM-dd''T''HH:mm:ss''Z''') as computed_at
        FROM user_events
        GROUP BY 
            TUMBLE(ts, INTERVAL '1' HOUR), 
            user_id
    """)

    # avg_dwell_time
    stmt_set.add_insert_sql("""
        INSERT INTO feature_store
        SELECT 
            CONCAT(user_id, ':avg_dwell_time') as kafka_key,
            user_id as entity_id,
            'avg_dwell_time' as feature_name,
            CAST(AVG(dwell_time_ms) AS STRING) as feature_value,
            DATE_FORMAT(TUMBLE_END(ts, INTERVAL '1' HOUR), 'yyyy-MM-dd''T''HH:mm:ss''Z''') as computed_at
        FROM user_events
        GROUP BY 
            TUMBLE(ts, INTERVAL '1' HOUR), 
            user_id
    """)

    # engagement_rate
    stmt_set.add_insert_sql("""
        INSERT INTO feature_store
        SELECT 
            CONCAT(content_id, ':engagement_rate') as kafka_key,
            content_id as entity_id,
            'engagement_rate' as feature_name,
            CAST(
                CASE 
                    WHEN SUM(CASE WHEN event_type = 'view' THEN 1 ELSE 0 END) = 0 THEN 0.0
                    ELSE CAST(SUM(CASE WHEN event_type IN ('like', 'share') THEN 1 ELSE 0 END) AS DOUBLE) / SUM(CASE WHEN event_type = 'view' THEN 1 ELSE 0 END)
                END AS STRING
            ) as feature_value,
            DATE_FORMAT(HOP_END(ts, INTERVAL '5' MINUTE, INTERVAL '15' MINUTE), 'yyyy-MM-dd''T''HH:mm:ss''Z''') as computed_at
        FROM user_events
        GROUP BY 
            HOP(ts, INTERVAL '5' MINUTE, INTERVAL '15' MINUTE), 
            content_id
    """)

    # category_affinity_score (regular join)
    stmt_set.add_insert_sql("""
        INSERT INTO feature_store
        SELECT 
            CONCAT(u.user_id, ':category_affinity_score_', c.category) as kafka_key,
            u.user_id as entity_id,
            CONCAT('category_affinity_score_', c.category) as feature_name,
            CAST(COUNT(1) AS STRING) as feature_value,
            DATE_FORMAT(TUMBLE_END(u.ts, INTERVAL '1' HOUR), 'yyyy-MM-dd''T''HH:mm:ss''Z''') as computed_at
        FROM user_events u
        JOIN content_metadata c
          ON u.content_id = c.content_id
        GROUP BY 
            TUMBLE(u.ts, INTERVAL '1' HOUR), 
            u.user_id,
            c.category
    """)

    stmt_set.execute().wait()

if __name__ == '__main__':
    main()
