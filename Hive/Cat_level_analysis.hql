--
Create Hive table → load data --> for categorical-level review analysis
--
set hive.execution.engine=mr;
set hive.fetch.task.conversion=minimal; 
ADD JAR /usr/lib/hive-hcatalog/share/hcatalog/hive-hcatalog-core.jar;

CREATE EXTERNAL TABLE reviews (
    rating FLOAT,
    title STRING,
    text STRING,
    asin STRING,
    parent_asin STRING,
    user_id STRING,
    `timestamp` STRING,
    helpful_vote INT,
    verified_purchase BOOLEAN,
    category STRING
)
ROW FORMAT SERDE 'org.apache.hive.hcatalog.data.JsonSerDe'
LOCATION '/user/NetId_nyu_edu/cleaned_project_data/';


SELECT
    r.category,
    r.num_reviews,
    a.avg_rating
FROM
    (
        SELECT
            category,
            COUNT(*) AS num_reviews
        FROM reviews
        GROUP BY category
    ) r
JOIN
    (
        SELECT
            category,
            AVG(CAST(rating AS INT)) AS avg_rating
        FROM reviews
        GROUP BY category
    ) a
ON r.category = a.category
ORDER BY r.num_reviews DESC;






