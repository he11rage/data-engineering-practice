DROP TABLE IF EXISTS analytics.codex_s3_test;

CREATE TABLE IF NOT EXISTS analytics.codex_s3_test
(
    id Int64,
    name String,
    value Float64
)
ENGINE = S3(
    cloudru_s3,
    url = 'https://s3.cloud.ru/de-course-bucket/test/codex_df/*.parquet'
);

SELECT id, name, value
FROM analytics.codex_s3_test
ORDER BY id
FORMAT PrettyCompact;
