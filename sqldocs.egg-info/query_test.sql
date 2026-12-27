/*
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
SUMMARY
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
Name: customer_churn_analysis
Created Date: 2025-01-10
Description: Identifies customers with high churn probability based on their last purchase date, activity frequency and product category. Used by the retention team to trigger re-engagement campaigns.
References: Ticket JIRA 821

━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
DEPENDECIES AND RELATED PROGRAMS
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

• campaign_trigger.py
• retention_dashboard.twbx
• customer_segmentation.sql

━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
PRODUCTS
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

  #  | Table                                  | Type               | Process          | Description
  ---|----------------------------------------+--------------------+------------------+------------------------------
  01 | prod_gold.marketing.churn_candidates   | CREATE OR REPLACE  | Job              | Final table with customers flagged as high churn risk, with their last activity date and segment.
  02 | prod_gold.marketing.churn_summary      | CREATE OR REPLACE  | Job              | Aggregated summary of churn candidates by product category and segment, used for executive reporting.

━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
SOURCES
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

  #  | Schema                    | Table               | Use
  ---|---------------------------+---------------------+------------------------------------------
  01 | prod_bronze.crm           | customers           | Customer master data (name, segment).
  02 | prod_bronze.sales         | transactions        | Purchase history used for last purchase date and frequency.
  03 | prod_gold.marketing       | campaign_history    | Active campaigns, to exclude customers already contacted.
  04 | prod_silver.product       | catalog             | Product category of each transaction.

━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
HISTORICAL VERSIONS
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

  Version | Date       | Author      | Change
  --------|------------|-------------|--------------------------------------------------------------
  01      | 2025-01-10 | john.doe    | Initial creation of churn analysis query.
  02      | 2025-02-03 | jane.smith  | Added product category filter and adjusted inactivity threshold from 60 to 45 days.
  03      | 2025-03-15 | john.doe    | Included campaign_history source to exclude customers already contacted.
  04      | 2026-12-26 | TODO        | Reconstructed for the new framework: each product is created with CREATE OR REPLACE; churn_summary reads from churn_candidates instead of the CTE of the previous statement.

━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
TRANSFORMATION ARCHITECTURE
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

[Step 1] → Filter active customers from the last 12 months
  * Aggregates transactions per customer over the last 12 months.
  * Gets the last purchase date and the total number of transactions.

[Step 2] → Calculate inactivity days and flag churn candidates
  * Days inactive are measured from the last purchase date to today.
  * High risk above 45 days, medium risk above 30 days.

[Step 3] → Exclude customers already contacted in active campaigns
  * Only currently active campaigns are excluded; historical ones are kept.

[Step 4] → Enrich with product category of the last purchase
  * Joins the transaction of the last purchase date to get its category.

[Step 5] → Final output: churn candidates table
  * Keeps one row per customer with risk level and last product category.

[Step 6] → Aggregated summary by category, segment and risk
  * Counts customers and averages inactivity days for executive reporting.

━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
TECHNICAL NOTES
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

• Churn thresholds (30 and 45 days) are hardcoded in the CASE expression.
• The product category joins on the last purchase date, so customers with several purchases that day may appear more than once.
*/

-- STEP 1: Filter active customers from the last 12 months
CREATE OR REPLACE TABLE prod_gold.marketing.churn_candidates AS
WITH active_customers AS (
    SELECT
        customer_id,
        MAX(transaction_date) AS last_purchase_date,
        COUNT(*) AS total_transactions
    FROM prod_bronze.sales.transactions
    WHERE transaction_date >= DATEADD(MONTH, -12, CURRENT_DATE)
    GROUP BY customer_id
),

-- STEP 2: Calculate inactivity days and flag churn candidates
churn_flags AS (
    SELECT
        c.customer_id,
        c.customer_name,
        c.segment,
        ac.last_purchase_date,
        ac.total_transactions,
        DATEDIFF(DAY, ac.last_purchase_date, CURRENT_DATE) AS days_inactive,
        CASE
            WHEN DATEDIFF(DAY, ac.last_purchase_date, CURRENT_DATE) > 45 THEN 'High Risk'
            WHEN DATEDIFF(DAY, ac.last_purchase_date, CURRENT_DATE) > 30 THEN 'Medium Risk'
            ELSE 'Low Risk'
        END AS churn_risk
    FROM prod_bronze.crm.customers c
    INNER JOIN active_customers ac ON c.customer_id = ac.customer_id
),

-- STEP 3: Exclude customers already contacted in active campaigns
filtered_churn AS (
    SELECT cf.*
    FROM churn_flags cf
    LEFT JOIN prod_gold.marketing.campaign_history ch
        ON cf.customer_id = ch.customer_id
        AND ch.campaign_status = 'active' -- NT: Only exclude customers in currently active campaigns, not historical ones
    WHERE ch.customer_id IS NULL
      AND cf.churn_risk IN ('High Risk', 'Medium Risk')
),

-- STEP 4: Enrich with product category of last purchase
enriched AS (
    SELECT
        fc.*,
        p.category AS last_product_category
    FROM filtered_churn fc
    LEFT JOIN prod_bronze.sales.transactions t
        ON fc.customer_id = t.customer_id
        AND t.transaction_date = fc.last_purchase_date -- NT: Join on last purchase date to get the most recent product category
    LEFT JOIN prod_silver.product.catalog p
        ON t.product_id = p.product_id
)

-- STEP 5: Final output - churn candidates table
SELECT
    customer_id,
    customer_name,
    segment,
    last_purchase_date,
    days_inactive,
    churn_risk,
    last_product_category,
    CURRENT_TIMESTAMP AS load_timestamp
FROM enriched;

-- STEP 6: Aggregated summary by category and segment
CREATE OR REPLACE TABLE prod_gold.marketing.churn_summary AS
SELECT
    last_product_category,
    segment,
    churn_risk,
    COUNT(*) AS total_customers,
    ROUND(AVG(days_inactive), 1) AS avg_days_inactive
FROM prod_gold.marketing.churn_candidates
GROUP BY last_product_category, segment, churn_risk
ORDER BY total_customers DESC;
