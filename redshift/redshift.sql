CREATE TABLE public.deal_f (
    title character varying(256) ENCODE lzo,
    editors_note character varying(5000) ENCODE lzo,
    date_key BIGINT,
    deal_price FLOAT8,
    original_price FLOAT8,
    deal_finder_key character varying(256) ENCODE lzo,
    store_key character varying(256) ENCODE lzo,
    is_initial_read bool,
    comment_count character varying(256) ENCODE lzo,
    views FLOAT8,
    vote_count character varying(256) ENCODE lzo
) DISTSTYLE AUTO;

CREATE TABLE public.dim_deal_finder (
    deal_finder character varying(256) ENCODE lzo,
    deal_finder_key character varying(256) ENCODE lzo
) DISTSTYLE AUTO;

CREATE TABLE public.dim_store (
    store character varying(256) ENCODE lzo,
    store_key character varying(256) ENCODE lzo,
    store_address character varying(256) ENCODE lzo,
    start_date BIGINT,
    end_date BIGINT
) DISTSTYLE AUTO;

CREATE TABLE public.deal_tags (
    title character varying(256),
    tag character varying(128),
    date_key BIGINT,
    batch_date character varying(10),
    batch_hour INTEGER
);

COPY dev.public.deal_f FROM 's3://slickdeals-etl-bucket/data_warehouse/deal_f/date=YYYY-MM-DD/hour=H' IAM_ROLE 'arn:aws:iam::account:role/redshift-copy' FORMAT AS PARQUET;

COPY dev.public.dim_deal_finder FROM 's3://slickdeals-etl-bucket/data_warehouse/dim_deal_finder/date=YYYY-MM-DD/hour=H' IAM_ROLE 'arn:aws:iam::account:role/redshift-copy' FORMAT AS PARQUET;

COPY dev.public.dim_store FROM 's3://slickdeals-etl-bucket/data_warehouse/dim_store/date=YYYY-MM-DD/hour=H' IAM_ROLE 'arn:aws:iam::account:role/redshift-copy' FORMAT AS PARQUET;

COPY dev.public.deal_tags FROM 's3://slickdeals-etl-bucket/data_warehouse/deal_tags/date=YYYY-MM-DD/hour=H' IAM_ROLE 'arn:aws:iam::account:role/redshift-copy' FORMAT AS PARQUET;

SELECT *
FROM public.deal_f f
INNER JOIN public.dim_deal_finder df on df.deal_finder_key = f.deal_finder_key
INNER JOIN public.dim_store ds on ds.store_key = f.store_key;

--Show deals with over 1000 views and rank them in desending order
--Show deal_finder with over 1000 views and rank them in descending order

--Show all deals with address changes
WITH CTE AS (
SELECT f.title, COUNT(DISTINCT ds.store_address) OVER(PARTITION BY ds.store) count_distinct_store_address
FROM public.deal_f f
INNER JOIN public.dim_store ds on ds.store_key = f.store_key
)

SELECT * FROM CTE WHERE count_distinct_store_address>=2;

--Redshift Trick
WITH CTE AS (
SELECT f.title, ds.store, ds.start_date, ds.end_date, DENSE_RANK() OVER(PARTITION BY ds.store Order By ds.store_address) store_rank
FROM public.deal_f f
INNER JOIN public.dim_store ds on ds.store_key = f.store_key
)

, CTE_RANK AS (
SELECT *, max(store_rank) OVER (PARTITION BY store) distinct_count
FROM CTE
)

SELECT distinct store FROM CTE_RANK WHERE distinct_count>=2;

SELECT tag, COUNT(*) AS deal_count
FROM public.deal_tags
WHERE tag IS NOT NULL
GROUP BY tag
ORDER BY deal_count DESC;

SELECT t.tag, AVG(f.deal_price) AS avg_deal_price
FROM public.deal_tags t
INNER JOIN public.deal_f f ON f.title = t.title
WHERE t.tag IS NOT NULL
GROUP BY t.tag
ORDER BY avg_deal_price DESC;
