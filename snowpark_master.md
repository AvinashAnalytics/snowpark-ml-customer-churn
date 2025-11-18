# 🎓 SNOWPARK COMPLETE MASTERCLASS - MULTI-PART DEEP LEARNING GUIDE

## 📘 Complete Course Structure

This comprehensive guide  that take you from absolute beginner to production-ready Snowpark expert. Each part builds on the previous, with deep theoretical foundations followed by hands-on practice.

---

# PART 1: SNOWPARK FUNDAMENTALS - THE THEORY 🧠

## 1.1 What is Snowpark? (Simple Explanation)

### The Simplest Definition

Imagine you have a **massive dataset in Snowflake** (like our project's 805,549 retail transactions). You want to process it with Python. You have two options:

**❌ OLD WAY (Without Snowpark):**
```
1. Extract data from Snowflake → Download to your laptop (1.2 GB over network)
2. Process with Pandas → Your laptop struggles (RAM exhausted)
3. Upload results back → Slow, expensive (egress fees + time)
⏱️ Total Time: 15-30 minutes | 💰 Cost: High | 🔴 Risk: OOM errors
```

**✅ NEW WAY (With Snowpark):**
```
1. Write Python code on your laptop (< 1 KB of instructions)
2. Code runs INSIDE Snowflake's powerful computers (100+ CPUs in parallel)
3. Only final results come back to you (5,878 rows = 50 KB)
⏱️ Total Time: 5-15 seconds | 💰 Cost: Low | 🟢 Risk: None
```

**Visual Comparison:**
```
 OLD WAY (Pandas):                  NEW WAY (Snowpark):
 ==================                 ===================
 
 [Snowflake]                        [Snowflake]
      │                                  │
      │ ⬇️ Download                      │ ⬇️ Send query (1 KB)
      │ 1.2 GB                           │
      │ 15 min                           │ 0.1 sec
      ▼                                  ▼
 [Your Laptop]                      [Snowflake Warehouse]
   💻 4 GB RAM                         🖥️ 100+ CPUs
   🔴 Crashes!                         ⚡ Processes 805K rows
                                        │ in 5 seconds
                                        │
                                        │ ⬆️ Return results (50 KB)
                                        │ 0.5 sec
                                        ▼
                                   [Your Laptop]
                                     💻 Receives 5,878 rows
                                     ✅ Success!

 Result: ❌ Failure                 Result: ✅ Success (18x faster)
```

**Analogy:**
- **Without Snowpark:** Downloading entire library to read 1 chapter → Impossible
- **With Snowpark:** Telling librarian "Find summary of Chapter 5" → Efficient

### Key Principle

**"Data doesn't move. Compute moves to data."**

Instead of downloading data to process it, Snowpark sends your **instructions** to Snowflake, processes data **server-side**, and returns only **final results**.

---

## 1.2 Snowpark Architecture - Deep Dive 🏗️

### The Two-Layer Architecture

```
┌────────────────────────────────────────────────────────────────┐
│                    YOUR LAPTOP (CLIENT SIDE)                   │
│                                                                 │
│  ┌──────────────────────────────────────────────────────┐    │
│  │  Snowpark Python Library                             │    │
│  │  ┌────────────────────────────────────────────────┐  │    │
│  │  │  You write:                                    │  │    │
│  │  │  df = session.table("RAW_ONLINE_RETAIL")      │  │    │
│  │  │  df_filtered = df.filter(col("QUANTITY") > 0)  │  │    │
│  │  │  df_result = df_filtered.group_by("CUSTOMER") │  │    │
│  │  └────────────────────────────────────────────────┘  │    │
│  │                                                        │    │
│  │  ┌────────────────────────────────────────────────┐  │    │
│  │  │  Snowpark builds SQL:                          │  │    │
│  │  │  SELECT CUSTOMER, SUM(QUANTITY * PRICE)        │  │    │
│  │  │  FROM RAW_ONLINE_RETAIL                        │  │    │
│  │  │  WHERE QUANTITY > 0                            │  │    │
│  │  │  GROUP BY CUSTOMER                             │  │    │
│  │  └────────────────────────────────────────────────┘  │    │
│  │                                                        │    │
│  │  ✈️  Sends SQL query (NOT data!)                      │    │
│  └──────────────────────────────────────────────────────┘    │
└─────────────────────────────┬───────────────────────────────────┘
                              │
                              │ ⚡ Network: Only SQL query travels
                              ▼
┌────────────────────────────────────────────────────────────────┐
│                 SNOWFLAKE (SERVER SIDE)                        │
│                                                                 │
│  ┌──────────────────────────────────────────────────────┐    │
│  │  Query Optimizer                                     │    │
│  │  - Analyzes SQL                                      │    │
│  │  - Creates execution plan                            │    │
│  │  - Decides how to distribute work                    │    │
│  └──────────────────────────────────────────────────────┘    │
│                              │                                  │
│                              ▼                                  │
│  ┌──────────────────────────────────────────────────────┐    │
│  │  Distributed Execution                               │    │
│  │  ┌──────┐  ┌──────┐  ┌──────┐  ┌──────┐           │    │
│  │  │ CPU1 │  │ CPU2 │  │ CPU3 │  │ CPU4 │  ...      │    │
│  │  └──────┘  └──────┘  └──────┘  └──────┘           │    │
│  │  Process 1M rows in parallel across 100s of CPUs    │    │
│  └──────────────────────────────────────────────────────┘    │
│                              │                                  │
│                              ▼                                  │
│  ┌──────────────────────────────────────────────────────┐    │
│  │  Final Results (Small!)                              │    │
│  │  CUSTOMER_ID | TOTAL_AMOUNT                          │    │
│  │  ─────────────────────────────                       │    │
│  │  C001        | 5000                                  │    │
│  │  C002        | 7500                                  │    │
│  │  C003        | 3200                                  │    │
│  └──────────────────────────────────────────────────────┘    │
│                                                                 │
│  ✈️  Sends back ONLY final results (not raw data!)             │
└─────────────────────────────┬───────────────────────────────────┘
                              │
                              │ ⚡ Network: Only 3 rows returned!
                              ▼
┌────────────────────────────────────────────────────────────────┐
│                    YOUR LAPTOP (CLIENT SIDE)                   │
│                                                                 │
│  results = df_result.collect()                                │
│  # You get: [Row(CUSTOMER_ID='C001', TOTAL=5000), ...]       │
└────────────────────────────────────────────────────────────────┘
```

### What Happens at Each Step?

| Step | Where | What Happens | Example |
|------|-------|--------------|---------|
| **1. Code Writing** | Client | You write Snowpark Python code | `df.filter(col("AMOUNT") > 100)` |
| **2. Query Building** | Client | Snowpark translates to SQL (lazy) | `WHERE AMOUNT > 100` added to query plan |
| **3. Query Sending** | Network | SQL sent to Snowflake | Only text query travels (few KB) |
| **4. Query Optimization** | Server | Snowflake optimizes execution | Decides partition strategy, parallelism |
| **5. Execution** | Server | Data processed in warehouse | 1M rows → filtered, aggregated in seconds |
| **6. Result Return** | Network | Final results sent back | 100 rows returned (not 1M!) |
| **7. Client Receives** | Client | You get final data | Print, analyze, visualize |

---

## 1.3 Why Snowpark Matters - The Business Case 💼

### Problem: Traditional Data Processing

**Scenario:** You have 805,549 customer transactions in Snowflake (like our RAW_ONLINE_RETAIL table). You want to calculate churn risk.

**Traditional Approach (Pandas):**
```python
# ❌ This is TERRIBLE!
import pandas as pd
import snowflake.connector

# 1. Connect and download ALL data
conn = snowflake.connector.connect(...)
cursor = conn.cursor()
cursor.execute("SELECT * FROM RAW_ONLINE_RETAIL")  # 805K rows!

# 2. Load into Pandas (YOUR LAPTOP!)
df = pd.DataFrame(cursor.fetchall())  # 💥 Out of Memory!

# 3. Process (if it even loads)
df_filtered = df[df['QUANTITY'] > 0]
df_grouped = df_filtered.groupby('CUSTOMER_ID')['PRICE'].sum()
```

**Problems:**
- ❌ Downloads 805K rows (1+ GB) over network → **SLOW**
- ❌ Loads into laptop memory → **CRASHES**
- ❌ Pandas runs on 1 CPU → **INEFFICIENT**
- ❌ Must upload results back → **MORE NETWORK**
- ❌ Data leaves Snowflake → **SECURITY RISK**

---

### Solution: Snowpark Approach

```python
# ✅ This is SMART!
from snowflake.snowpark import Session
from snowflake.snowpark.functions import col, sum as sum_

# 1. Create session (connection only)
session = Session.builder.configs(connection_params).create()

# 2. Build query (NO DATA DOWNLOADED!)
df = session.table("RAW_ONLINE_RETAIL")  # Reference to 805K rows
df_filtered = df.filter(col("QUANTITY") > 0)  # Still no download
df_grouped = df_filtered.group_by("CUSTOMER_ID").agg(sum_(col("QUANTITY") * col("PRICE")))

# 3. Execute in Snowflake (ONE LINE!)
results = df_grouped.collect()  # Only final results downloaded (5,878 customers)!
```

**Benefits:**
- ✅ No data movement until final results → **FAST**
- ✅ Runs on Snowflake's 100+ CPUs → **PARALLEL**
- ✅ Processes 805K rows in seconds → **SCALABLE**
- ✅ Returns only aggregated results (5,878 customers) → **EFFICIENT**
- ✅ Data never leaves Snowflake → **SECURE**

---

### Cost Comparison - Real Project Example

**Scenario:** Calculate RFM features for 5,878 customers from 805,549 transactions

| Approach | Network Transfer | Compute Time | Warehouse Cost | Egress Cost | Developer Time | Total Cost |
|----------|------------------|--------------|----------------|-------------|----------------|------------|
| **Pandas** | 1.2 GB download + 80 MB upload | 25 min (1 CPU) | $0 (laptop) | $0.09/GB × 1.28 GB = $0.12 | 25 min × $50/hr = $20.83 | **$20.95** |
| **Snowpark** | 150 KB (SQL + results) | 12 seconds (128 CPUs) | $0.003 (XS warehouse) | $0.09/GB × 0.00015 GB = $0.00001 | 12 sec × $50/hr = $0.17 | **$0.17** |

**Snowpark Savings:**
- ⚡ **125x faster** (25 min → 12 sec)
- 💰 **123x cheaper** ($20.95 → $0.17)
- 🔒 **100% secure** (data never leaves Snowflake)
- ♻️ **Scalable** (works for 1M or 1B rows with same code)

**Annual Impact (100 runs/month):**
- Pandas approach: 100 × $20.95 × 12 = **$25,140/year**
- Snowpark approach: 100 × $0.17 × 12 = **$204/year**
- **Total Savings: $24,936/year** 💰

**Additional Benefits:**
- ✅ No memory errors (Snowflake handles data size)
- ✅ Automatic parallelization (use all warehouse CPUs)
- ✅ Built-in fault tolerance (Snowflake handles retries)
- ✅ Version control friendly (Python code, not SQL strings)
- ✅ Compliance ready (data governance in Snowflake)

---

## 1.4 Snowpark vs Traditional SQL - When to Use Each? 🤔

### Comparison Table

| Task | SQL | Snowpark | Winner | Why? |
|------|-----|----------|--------|------|
| **Simple SELECT** | `SELECT * FROM SALES` | `session.table("SALES")` | **SQL** | More concise |
| **Complex Transformations** | 100 lines of nested CTEs | 20 lines of chained methods | **Snowpark** | More readable |
| **Dynamic Queries** | String concatenation (messy) | Programmatic logic | **Snowpark** | Safer, cleaner |
| **Machine Learning** | Not possible | Full ML pipelines | **Snowpark** | Only option |
| **Iteration/Loops** | Cursors (slow) | Python loops + DataFrames | **Snowpark** | Flexible |
| **Version Control** | Hard to test | Unit testable | **Snowpark** | Better DevOps |
| **Reusability** | Copy-paste | Functions & classes | **Snowpark** | Modular |

### Real Example: Dynamic Filtering

**SQL (Messy):**
```sql
-- How do you handle optional filters in SQL?
CREATE OR REPLACE PROCEDURE filter_sales(
    country VARCHAR DEFAULT NULL,
    min_amount FLOAT DEFAULT NULL,
    start_date DATE DEFAULT NULL
)
AS
$$
BEGIN
    -- Ugly conditional logic
    IF country IS NOT NULL AND min_amount IS NOT NULL THEN
        SELECT * FROM SALES 
        WHERE COUNTRY = :country AND AMOUNT > :min_amount;
    ELSEIF country IS NOT NULL THEN
        SELECT * FROM SALES WHERE COUNTRY = :country;
    -- ... many more conditions
    END IF;
END;
$$;
```

**Snowpark (Clean):**
```python
def filter_sales(session, country=None, min_amount=None, start_date=None):
    """Dynamically filter sales based on provided parameters."""
    df = session.table("SALES")
    
    if country:
        df = df.filter(col("COUNTRY") == country)
    
    if min_amount:
        df = df.filter(col("AMOUNT") > min_amount)
    
    if start_date:
        df = df.filter(col("DATE") >= start_date)
    
    return df

# Usage
df_filtered = filter_sales(session, country="USA", min_amount=1000)
results = df_filtered.collect()
```

**Benefits:**
- ✅ Readable: Clear if/then logic
- ✅ Testable: Can unit test with mocks
- ✅ Reusable: Import as library function
- ✅ Type-safe: IDE autocomplete

---

# PART 2: LAZY VS EAGER EXECUTION - THE DEEP DIVE ⚡

## 2.1 What is Lazy Evaluation? (Core Concept)

### Simple Definition

**Lazy Evaluation:** When you write Snowpark code, **nothing actually runs** until you explicitly ask for results. It's like writing a recipe without cooking.

**Analogy:**
```
You (Chef):
- Write recipe: "Chop onions" → ✏️ Written
- Write recipe: "Fry in pan" → ✏️ Written  
- Write recipe: "Add spices" → ✏️ Written
❌ NO COOKING YET!

- Say: "COOK IT NOW!" → 👨‍🍳 NOW cooking happens!
```

### Code Example

```python
from snowflake.snowpark import Session
from snowflake.snowpark.functions import col

# 1. Connect to Snowflake
session = Session.builder.configs(config).create()

# 2. Create DataFrame reference (LAZY - no query!)
df = session.table("RAW_ONLINE_RETAIL")  
# ⚡ This does NOT run a query!
# ⚡ Snowpark just remembers: "I need to read RAW_ONLINE_RETAIL table"

# 3. Add filter (LAZY - no query!)
df_filtered = df.filter(col("QUANTITY") > 0)
# ⚡ This does NOT run a query!
# ⚡ Snowpark just remembers: "I need to filter QUANTITY > 0"

# 4. Add aggregation (LAZY - no query!)
df_grouped = df_filtered.group_by("CUSTOMER_ID").agg(sum_(col("QUANTITY") * col("PRICE")))
# ⚡ This does NOT run a query!
# ⚡ Snowpark just remembers: "I need to group and sum"

# 5. NOW execute (EAGER - query runs!)
results = df_grouped.collect()
# 🚀 NOW Snowflake executes the entire query!
```

### What Snowpark Does Behind the Scenes

```python
# When you write:
df = session.table("RAW_ONLINE_RETAIL")
df_filtered = df.filter(col("QUANTITY") > 0)
df_grouped = df_filtered.group_by("CUSTOMER_ID").agg(sum_(col("QUANTITY") * col("PRICE")))

# Snowpark builds this SQL (but doesn't run it):
"""
SELECT CUSTOMER_ID, SUM(QUANTITY * PRICE) AS TOTAL_REVENUE
FROM RAW_ONLINE_RETAIL
WHERE QUANTITY > 0
GROUP BY CUSTOMER_ID
"""

# Only when you call .collect(), this SQL executes!
```

---

## 2.2 What is Eager Evaluation? (The Trigger)

### Simple Definition

**Eager Evaluation:** Operations that **force execution** of all pending lazy operations. Like saying "Cook the recipe NOW!"

### All Eager Operations

| Operation | What It Does | Returns | Use Case |
|-----------|-------------|---------|----------|
| **`.collect()`** | Execute query, return ALL rows | `List[Row]` | Get all data |
| **`.show(n)`** | Execute query, print first n rows | None (prints) | Debugging |
| **`.count()`** | Execute query, return row count | `int` | Validate data size |
| **`.first()`** | Execute query, return first row | `Row` or `None` | Quick peek |
| **`.to_pandas()`** | Execute query, return pandas DF | `pd.DataFrame` | Local analysis |
| **`.write.save_as_table()`** | Execute query, save to Snowflake | None | Materialize results |
| **`.write.mode().save_as_table()`** | Execute and save (overwrite/append) | None | Production tables |

---

## 2.3 Lazy vs Eager - Visual Comparison 📊

### Lazy Operations (Query Plan Building)

```python
# ALL of these are LAZY (no execution)

df = session.table("RAW_ONLINE_RETAIL")                    # ✏️ Plan: Read RAW_ONLINE_RETAIL
df = df.select("CUSTOMER_ID", "QUANTITY", "PRICE")        # ✏️ Plan: Select 3 columns
df = df.filter(col("QUANTITY") > 0)            # ✏️ Plan: Add WHERE clause
df = df.with_column("TOTAL", col("QUANTITY") * col("PRICE")) # ✏️ Plan: Compute new column
df = df.group_by("CUSTOMER_ID").agg(sum_("TOTAL")) # ✏️ Plan: Aggregate

# 💡 At this point: NO QUERY HAS RUN!
# 💡 Snowpark has built a query plan, but hasn't sent it to Snowflake
```

**Visual Representation:**
```
┌─────────────────────────────────────────────┐
│  CLIENT SIDE (Your Code)                    │
│                                              │
│  df = session.table("RAW_ONLINE_RETAIL")    │
│         ↓ (lazy)                             │
│  df = df.filter(col("QUANTITY") > 0)        │
│         ↓ (lazy)                             │
│  df = df.group_by("CUSTOMER").agg(sum())    │
│         ↓ (lazy)                             │
│  [Query Plan Built]                          │
│  ❌ NO DATA TRANSFERRED YET!                 │
└─────────────────────────────────────────────┘

         NO NETWORK ACTIVITY ⚡
         NO SNOWFLAKE QUERY ⚡
```

---

### Eager Operations (Query Execution)

```python
# ANY of these will EXECUTE the entire query plan

# Option 1: Collect all results
results = df.collect()  # 🚀 EXECUTES!
# Returns: [Row(CUSTOMER_ID='C1', SUM=5000), Row(...), ...]

# Option 2: Show first 10 rows
df.show(10)  # 🚀 EXECUTES!
# Prints:
# ------------------------------------------------
# |"CUSTOMER_ID"  |"SUM(AMOUNT)"               |
# ------------------------------------------------
# |C001           |5000                        |
# |C002           |7500                        |
# ------------------------------------------------

# Option 3: Count rows
num_customers = df.count()  # 🚀 EXECUTES!
# Returns: 1523

# Option 4: Save to table
df.write.mode("overwrite").save_as_table("CUSTOMER_SUMMARY")  # 🚀 EXECUTES!
```

**Visual Representation:**
```
┌─────────────────────────────────────────────┐
│  CLIENT SIDE                                 │
│                                              │
│  results = df.collect()  ← EAGER!           │
│         ↓                                    │
└─────────┼───────────────────────────────────┘
          │
          ▼  ⚡ SQL Query Sent!
┌─────────────────────────────────────────────┐
│  SNOWFLAKE SERVER                            │
│                                              │
│  Receives SQL:                               │
│  SELECT CUSTOMER_ID, SUM(QUANTITY * PRICE)  │
│  FROM RAW_ONLINE_RETAIL                      │
│  WHERE QUANTITY > 0                          │
│  GROUP BY CUSTOMER_ID                        │
│         ↓                                    │
│  [Executes on 100 CPUs]                     │
│         ↓                                    │
│  Returns: 1,523 rows                         │
└─────────┼───────────────────────────────────┘
          │
          ▼  ⚡ Final Results Returned!
┌─────────────────────────────────────────────┐
│  CLIENT SIDE                                 │
│                                              │
│  results = [Row(...), Row(...), ...]        │
└─────────────────────────────────────────────┘
```

---

## 2.4 Why Lazy Evaluation Matters - Performance Magic ⚡

### Example: Bad vs Good Code

**❌ BAD CODE (Multiple Eager Calls):**
```python
# This code makes 3 SEPARATE queries to Snowflake!

# Query 1: Get high-value customers (>£1000 revenue)
df_high_value = session.table("RAW_ONLINE_RETAIL").filter((col("QUANTITY") * col("PRICE")) > 1000)
count1 = df_high_value.count()  # 🚀 QUERY 1 EXECUTES!

# Query 2: Get low-value customers
df_low_value = session.table("RAW_ONLINE_RETAIL").filter((col("QUANTITY") * col("PRICE")) <= 1000)
count2 = df_low_value.count()  # 🚀 QUERY 2 EXECUTES!

# Query 3: Get total
df_total = session.table("RAW_ONLINE_RETAIL")
count3 = df_total.count()  # 🚀 QUERY 3 EXECUTES!

print(f"High: {count1}, Low: {count2}, Total: {count3}")
```

**Network Activity:**
```
Client → Snowflake: Query 1 (scan entire SALES table)
Client ← Snowflake: count1 = 523

Client → Snowflake: Query 2 (scan entire SALES table AGAIN!)
Client ← Snowflake: count2 = 1477

Client → Snowflake: Query 3 (scan entire SALES table AGAIN!)
Client ← Snowflake: count3 = 2000

⏱️ Total Time: 15 seconds (3 full table scans!)
```

---

**✅ GOOD CODE (Single Lazy Query):**
```python
# This code makes 1 SINGLE query to Snowflake!

from snowflake.snowpark.functions import when, lit, sum as sum_, count

df = session.table("RAW_ONLINE_RETAIL")

# Build aggregation (LAZY)
df_summary = df.agg([
    count(when((col("QUANTITY") * col("PRICE")) > 1000, lit(1))).alias("HIGH_VALUE"),
    count(when((col("QUANTITY") * col("PRICE")) <= 1000, lit(1))).alias("LOW_VALUE"),
    count("*").alias("TOTAL")
])

# Execute once (EAGER)
result = df_summary.collect()[0]  # 🚀 SINGLE QUERY!

print(f"High: {result['HIGH_VALUE']}, Low: {result['LOW_VALUE']}, Total: {result['TOTAL']}")
```

**Network Activity:**
```
Client → Snowflake: Single aggregation query
Client ← Snowflake: Row(HIGH_VALUE=523, LOW_VALUE=1477, TOTAL=2000)

⏱️ Total Time: 2 seconds (1 table scan!)
```

**Performance Gain: 7.5x faster!** 🚀

---

## 2.5 Advanced Lazy Patterns - Query Optimization

### Pattern 1: Method Chaining (Recommended)

```python
# ✅ BEST: Chain operations before collecting
result = (
    session.table("RAW_ONLINE_RETAIL")
    .filter(col("QUANTITY") > 0)
    .filter(col("COUNTRY") == "United Kingdom")
    .group_by("CUSTOMER_ID")
    .agg(
        sum_(col("QUANTITY") * col("PRICE")).alias("TOTAL_REVENUE"),
        count("INVOICE").alias("NUM_ORDERS")
    )
    .filter(col("TOTAL_REVENUE") > 1000)
    .order_by(col("TOTAL_REVENUE").desc())
    .limit(10)
    .collect()  # 🚀 Single optimized query!
)

# Snowpark generates optimized SQL:
"""
SELECT CUSTOMER_ID, SUM(QUANTITY * PRICE) AS TOTAL_REVENUE, COUNT(INVOICE) AS NUM_ORDERS
FROM RAW_ONLINE_RETAIL
WHERE QUANTITY > 0 AND COUNTRY = 'United Kingdom'
GROUP BY CUSTOMER_ID
HAVING SUM(QUANTITY * PRICE) > 1000
ORDER BY TOTAL_REVENUE DESC
LIMIT 10
"""
```

---

### Pattern 2: Intermediate Variables (Also Good)

```python
# ✅ GOOD: Use intermediate variables, collect once
df = session.table("RAW_ONLINE_RETAIL")
df_uk = df.filter(col("COUNTRY") == "United Kingdom")
df_valid = df_uk.filter(col("QUANTITY") > 0)
df_summary = df_valid.group_by("CUSTOMER_ID").agg(sum_(col("QUANTITY") * col("PRICE")))
df_filtered = df_summary.filter(col("SUM(QUANTITY * PRICE)") > 1000)
df_top10 = df_filtered.order_by(col("SUM(QUANTITY * PRICE)").desc()).limit(10)

# Still lazy until here! ✏️
result = df_top10.collect()  # 🚀 NOW executes!
```

---

### Pattern 3: Premature Collection (Anti-Pattern)

```python
# ❌ BAD: Collecting too early
df = session.table("RAW_ONLINE_RETAIL").collect()  # 🚀 Downloads 805K rows!
# Now df is a Python list, not a Snowpark DataFrame
# You've lost all Snowpark benefits!

# This runs in Python (slow!)
filtered = [row for row in df if row["QUANTITY"] > 0]  # Pandas-style filtering
```

**Problem:** You've downloaded millions of rows to your laptop and are processing with Python instead of Snowflake's engine!

---

## 2.6 Lazy Execution - Mental Model 🧠

Think of Snowpark as a **translator** that converts Python → SQL:

```python
# What YOU write (Python)          →  What Snowpark generates (SQL)

session.table("RAW_ONLINE_RETAIL")  →  FROM RAW_ONLINE_RETAIL

.filter(col("QUANTITY") > 0)        →  WHERE QUANTITY > 0

.select("CUSTOMER_ID", "PRICE")     →  SELECT CUSTOMER_ID, PRICE

.group_by("CUSTOMER_ID")            →  GROUP BY CUSTOMER_ID

.agg(sum_(col("QUANTITY") * col("PRICE")))  →  SELECT CUSTOMER_ID, SUM(QUANTITY * PRICE)

.collect()                          →  [EXECUTE ENTIRE QUERY]
```

**Key Insight:** Snowpark is **NOT** a Python execution engine. It's a **SQL generator** that runs your code in Snowflake's warehouse!

---

## 2.7 Common Pitfalls & Troubleshooting 🔧

### Issue 1: "Why is my code hanging?"

**Problem:**
```python
# This code seems to hang forever!
df = session.table("RAW_ONLINE_RETAIL")
df_filtered = df.filter(col("QUANTITY") > 0)
# ... code sits here doing nothing
```

**Solution:** You forgot to trigger execution! Add an eager operation:
```python
df = session.table("RAW_ONLINE_RETAIL")
df_filtered = df.filter(col("QUANTITY") > 0)
result = df_filtered.show()  # ✅ Now it executes!
```

---

### Issue 2: "Out of Memory Error"

**Problem:**
```python
# ❌ This downloads 805K rows to your laptop!
results = session.table("RAW_ONLINE_RETAIL").collect()
# MemoryError: Unable to allocate 1.2 GB array
```

**Solution:** Aggregate first, collect later:
```python
# ✅ Only download summary (5,878 rows)
df = session.table("RAW_ONLINE_RETAIL")
df_summary = df.group_by("CUSTOMER_ID").agg(count("INVOICE"))
results = df_summary.collect()  # Only 5,878 rows!
```

---

### Issue 3: "Column not found error"

**Problem:**
```python
# ❌ SnowparkSQLException: column 'amount' does not exist
df.filter(col("amount") > 1000)
```

**Cause:** Snowflake column names are **UPPERCASE** by default!

**Solution:**
```python
# ✅ Use uppercase
df.filter(col("AMOUNT") > 1000)

# OR check columns first
print(df.columns)  # ['INVOICE', 'CUSTOMER_ID', 'AMOUNT', ...]
```

---

### Issue 4: "Connection timeout"

**Problem:**
```python
# ❌ SnowflakeOperationalError: connection timeout
session = Session.builder.configs(config).create()
```

**Troubleshooting Steps:**
```python
# 1. Check credentials
print(config['user'])       # Correct username?
print(config['account'])    # Correct account identifier?
print(config['warehouse'])  # Warehouse exists?

# 2. Test connection
import snowflake.connector
conn = snowflake.connector.connect(**config)
print("✅ Connection successful!")

# 3. Check warehouse is running
session.sql("SHOW WAREHOUSES").collect()

# 4. Start warehouse if suspended
session.sql("ALTER WAREHOUSE CHURN_WH RESUME").collect()
```

---

### Issue 5: "Query too slow"

**Problem:** Query takes 5+ minutes

**Diagnostic:**
```python
import time

# Time your query
start = time.time()
results = df.collect()
end = time.time()
print(f"⏱️ Execution time: {end - start:.2f} seconds")

# Check query plan
df.explain()
# Shows: SQL query, optimization steps, estimated cost
```

**Solutions:**
```python
# ✅ Filter early (push down predicates)
df = session.table("RAW_ONLINE_RETAIL") \
    .filter(col("QUANTITY") > 0) \  # Filter first!
    .filter(col("PRICE") > 0) \
    .group_by("CUSTOMER_ID").agg(sum_(col("QUANTITY") * col("PRICE")))

# ✅ Use clustering keys for large tables
session.sql("""
    ALTER TABLE RAW_ONLINE_RETAIL
    CLUSTER BY (INVOICE_DATE, CUSTOMER_ID)
""").collect()

# ✅ Scale up warehouse temporarily
session.sql("ALTER WAREHOUSE CHURN_WH SET WAREHOUSE_SIZE = LARGE").collect()
```

---

### Issue 6: "Type conversion errors"

**Problem:**
```python
# ❌ TypeError: Cannot convert StringType to IntegerType
df.with_column("YEAR", col("INVOICE_DATE").cast(IntegerType()))
```

**Solution:** Use proper casting:
```python
from snowflake.snowpark.functions import year, to_date
from snowflake.snowpark.types import IntegerType, DateType

# ✅ Extract year from date
df.with_column("YEAR", year(col("INVOICE_DATE")))

# ✅ Convert string to date
df.with_column("DATE", to_date(col("DATE_STRING"), "YYYY-MM-DD"))

# ✅ Cast numeric string to int
df.with_column("QUANTITY_INT", col("QUANTITY").cast(IntegerType()))
```

---

### Quick Reference: Common Errors

| Error Message | Cause | Solution |
|---------------|-------|----------|
| `column 'X' does not exist` | Wrong case (lowercase vs UPPERCASE) | Use `df.columns` to check, use UPPERCASE |
| `MemoryError` | Collecting too much data | Aggregate first, limit results |
| `Connection timeout` | Wrong credentials or warehouse down | Verify config, check warehouse status |
| `SQL compilation error` | Invalid SQL generated | Use `df.explain()` to see SQL, check syntax |
| `Object does not exist` | Table/view not found | Check database.schema.table path |
| `Warehouse not started` | Warehouse suspended | Resume warehouse with ALTER command |
| `Query too slow` | No filtering, no clustering | Filter early, add cluster keys, scale warehouse |

---

# PART 3: DATAFRAME OPERATIONS - THE COMPLETE GUIDE 📊

## 3.1 Creating DataFrames (4 Methods)

### Method 1: From Existing Table (Most Common)

```python
from snowflake.snowpark import Session

# Create session
session = Session.builder.configs(connection_params).create()

# Reference table (lazy - no data downloaded)
df = session.table("RAW_ONLINE_RETAIL")

# Check schema (actual project structure)
df.schema
# StructType([
#     StructField('INVOICE', StringType()),           # Invoice number (or 'C' prefix for cancellations)
#     StructField('STOCK_CODE', StringType()),        # Product code
#     StructField('DESCRIPTION', StringType()),       # Product description
#     StructField('QUANTITY', LongType()),            # Quantity ordered
#     StructField('INVOICE_DATE', TimestampType()),   # Transaction timestamp
#     StructField('PRICE', DecimalType(10, 2)),       # Unit price
#     StructField('CUSTOMER_ID', StringType()),       # Customer ID
#     StructField('COUNTRY', StringType())            # Country name
# ])

# Check column names (always UPPERCASE in Snowflake!)
print(df.columns)
# ['INVOICE', 'STOCK_CODE', 'DESCRIPTION', 'QUANTITY', 'INVOICE_DATE', 'PRICE', 'CUSTOMER_ID', 'COUNTRY']

# Quick data preview
df.show(5)
# -----------------------------------------------------------------------
# |"INVOICE"|"STOCK_CODE"|"DESCRIPTION"|"QUANTITY"|"PRICE"|"CUSTOMER_ID"|...
# -----------------------------------------------------------------------
# |536365   |85123A      |WHITE HANG...|6         |2.55   |17850        |...
# |536365   |71053       |WHITE METAL..|6         |3.39   |17850        |...
# |536365   |84406B      |CREAM CUPID..|8         |2.75   |17850        |...
# -----------------------------------------------------------------------

# Check data size (actual project: 805,549 rows)
row_count = df.count()
print(f"Total transactions: {row_count:,}")  # 805,549

# Check for nulls
df.select([
    count(when(col(c).isNull(), 1)).alias(f"{c}_nulls")
    for c in df.columns
]).show()
```

**💡 Pro Tip:** Always validate schema and row counts when working with new tables!
```

---

### Method 2: From SQL Query (Flexible)

```python
# Execute custom SQL
df = session.sql("""
    SELECT 
        CUSTOMER_ID,
        SUM(QUANTITY * PRICE) AS TOTAL_REVENUE,
        COUNT(DISTINCT INVOICE) AS NUM_ORDERS
    FROM RAW_ONLINE_RETAIL
    WHERE QUANTITY > 0 AND PRICE > 0
    GROUP BY CUSTOMER_ID
    HAVING SUM(QUANTITY * PRICE) > 1000
""")

# Now df is a Snowpark DataFrame with aggregated results
```

---

### Method 3: From Pandas (Small Data Only)

```python
import pandas as pd

# Create pandas DataFrame
pdf = pd.DataFrame({
    'CUSTOMER_ID': [1, 2, 3, 4, 5],
    'NAME': ['Alice', 'Bob', 'Carol', 'Dave', 'Eve'],
    'SCORE': [85, 92, 78, 88, 95]
})

# Upload to Snowflake as temporary table
df = session.create_dataframe(pdf)

# Save permanently
df.write.mode("overwrite").save_as_table("CUSTOMER_SCORES")
```

**⚠️ Warning:** Only use for small datasets (<10,000 rows). For large data, use staging + COPY INTO.

---

### Method 4: From Python Objects (Testing)

```python
from snowflake.snowpark import Row

# Create from list of rows
data = [
    Row(CUSTOMER_ID=1, NAME="Alice", AMOUNT=500),
    Row(CUSTOMER_ID=2, NAME="Bob", AMOUNT=750),
    Row(CUSTOMER_ID=3, NAME="Carol", AMOUNT=1200)
]

df = session.create_dataframe(data)
df.show()

# ------------------------------------------------
# |"CUSTOMER_ID"  |"NAME"  |"AMOUNT"           |
# ------------------------------------------------
# |1              |Alice   |500                |
# |2              |Bob     |750                |
# |3              |Carol   |1200               |
# ------------------------------------------------
```

---

## 3.2 Selection Operations - Choosing Columns

### Basic Selection

```python
from snowflake.snowpark.functions import col, lit

# Select specific columns
df.select("CUSTOMER_ID", "AMOUNT", "DATE")

# Select with col() (recommended for expressions)
df.select(
    col("CUSTOMER_ID"),
    col("AMOUNT"),
    col("DATE")
)

# Select all except some columns
df.drop("INTERNAL_ID", "METADATA")
```

---

### Selection with Expressions

```python
from snowflake.snowpark.functions import col, lit, concat

# Computed columns
df.select(
    col("CUSTOMER_ID"),
    (col("QUANTITY") * col("PRICE")).alias("TOTAL_AMOUNT"),
    lit("USD").alias("CURRENCY")
)

# String operations
df.select(
    col("CUSTOMER_ID"),
    concat(col("FIRST_NAME"), lit(" "), col("LAST_NAME")).alias("FULL_NAME")
)

# Conditional selection
from snowflake.snowpark.functions import when

df.select(
    col("CUSTOMER_ID"),
    col("AMOUNT"),
    when(col("AMOUNT") > 1000, lit("HIGH"))
        .when(col("AMOUNT") > 500, lit("MEDIUM"))
        .otherwise(lit("LOW"))
        .alias("CATEGORY")
)
```

---

### Renaming Columns

```python
# Rename during select
df.select(
    col("CUSTOMER_ID").alias("CUSTOMER"),
    col("AMOUNT").alias("TOTAL")
)

# Rename existing column
df.with_column_renamed("OLD_NAME", "NEW_NAME")

# Rename multiple
df.with_column_renamed("CUST_ID", "CUSTOMER_ID") \
  .with_column_renamed("AMT", "AMOUNT")
```

---

## 3.3 Filter Operations - Choosing Rows

### Simple Filters

```python
from snowflake.snowpark.functions import col

# Single condition
df.filter(col("AMOUNT") > 1000)
df.filter(col("COUNTRY") == "USA")
df.filter(col("STATUS") != "CANCELLED")

# Numeric comparisons
df.filter(col("QUANTITY") >= 10)
df.filter(col("PRICE") < 50.0)
```

---

### Complex Filters (AND/OR)

```python
# AND: Use & (must wrap each condition in parentheses!)
df.filter(
    (col("AMOUNT") > 1000) & 
    (col("COUNTRY") == "USA") &
    (col("DATE") >= "2023-01-01")
)

# OR: Use |
df.filter(
    (col("COUNTRY") == "USA") | 
    (col("COUNTRY") == "UK") |
    (col("COUNTRY") == "Canada")
)

# Combine AND/OR
df.filter(
    (col("AMOUNT") > 1000) & 
    (
        (col("COUNTRY") == "USA") | 
        (col("COUNTRY") == "UK")
    )
)
```

---

### String Filters

```python
# Identify cancellations (invoices starting with 'C')
df_cancellations = df.filter(col("INVOICE").startswith("C"))
print(f"Cancellations: {df_cancellations.count():,}")  # Project: ~9,288 cancellations

# Get valid transactions only (exclude cancellations)
df_valid = df.filter(~col("INVOICE").startswith("C"))  # ~ means NOT
print(f"Valid transactions: {df_valid.count():,}")  # Project: ~796,261 valid

# Contains (search product descriptions)
df_gift = df.filter(col("DESCRIPTION").contains("GIFT"))
df_christmas = df.filter(col("DESCRIPTION").contains("CHRISTMAS"))

# Multiple string conditions
df_seasonal = df.filter(
    col("DESCRIPTION").contains("CHRISTMAS") |
    col("DESCRIPTION").contains("HALLOWEEN") |
    col("DESCRIPTION").contains("EASTER")
)

# Ends with (email domains)
df_gmail = df.filter(col("EMAIL").endswith("@gmail.com"))

# Case-insensitive contains (Snowflake is case-insensitive by default)
df_gift_any_case = df.filter(col("DESCRIPTION").contains("gift"))  # Matches "GIFT", "Gift", "gift"

# Regex (advanced pattern matching)
from snowflake.snowpark.functions import regexp_like

# Find UK postcodes (pattern: SW1A 1AA)
df_uk_postcodes = df.filter(regexp_like(col("POSTCODE"), r"^[A-Z]{1,2}[0-9]{1,2} [0-9][A-Z]{2}$"))

# Find product codes with specific pattern
df_special_products = df.filter(regexp_like(col("STOCK_CODE"), r"^[0-9]{5}[A-Z]$"))
```

**Real Project Application:**
```python
# Clean dataset for RFM analysis
df_clean = (
    session.table("RAW_ONLINE_RETAIL")
    .filter(~col("INVOICE").startswith("C"))         # Exclude cancellations
    .filter(col("QUANTITY") > 0)                     # Positive quantities only
    .filter(col("PRICE") > 0)                        # Positive prices only
    .filter(col("CUSTOMER_ID").isNotNull())          # Must have customer ID
    .filter(col("CUSTOMER_ID") != "")                # Not empty string
)

print(f"Clean dataset: {df_clean.count():,} transactions")  # Project: ~392,669 clean rows
print(f"Unique customers: {df_clean.select('CUSTOMER_ID').distinct().count():,}")  # 5,878 customers
```
```

---

### Null Handling

```python
# Filter out nulls
df.filter(col("CUSTOMER_ID").isNotNull())

# Filter only nulls
df.filter(col("EMAIL").isNull())

# Multiple null checks
df.filter(
    col("CUSTOMER_ID").isNotNull() &
    col("AMOUNT").isNotNull()
)

# Fill nulls before filtering
df.fillna({"AMOUNT": 0, "COUNTRY": "UNKNOWN"})
```

---

### IN / NOT IN

```python
# IN clause
df.filter(col("COUNTRY").in_(["USA", "UK", "Canada"]))

# NOT IN
df.filter(~col("STATUS").in_(["CANCELLED", "REFUNDED"]))

# With variables
valid_statuses = ["COMPLETED", "SHIPPED", "DELIVERED"]
df.filter(col("STATUS").in_(valid_statuses))
```

---

## 3.4 Adding/Modifying Columns

### Add Single Column

```python
from snowflake.snowpark.functions import col, lit

# Simple calculated column
df = df.with_column("TOTAL", col("QUANTITY") * col("PRICE"))

# Add constant column
df = df.with_column("CURRENCY", lit("USD"))

# Conditional column
from snowflake.snowpark.functions import when

df = df.with_column(
    "IS_HIGH_VALUE",
    when(col("AMOUNT") > 1000, lit(True)).otherwise(lit(False))
)

# Column based on multiple conditions
df = df.with_column(
    "CUSTOMER_SEGMENT",
    when(col("TOTAL_REVENUE") > 10000, lit("VIP"))
    .when(col("TOTAL_REVENUE") > 5000, lit("Premium"))
    .when(col("TOTAL_REVENUE") > 1000, lit("Standard"))
    .otherwise(lit("Basic"))
)
```

---

### Add Multiple Columns

```python
# Method 1: Multiple with_column calls (verbose)
df = df.with_column("TOTAL", col("QTY") * col("PRICE"))
df = df.with_column("TAX", col("TOTAL") * 0.1)
df = df.with_column("GRAND_TOTAL", col("TOTAL") + col("TAX"))

# Method 2: Chaining (better)
df = (df
    .with_column("TOTAL", col("QTY") * col("PRICE"))
    .with_column("TAX", col("TOTAL") * 0.1)
    .with_column("GRAND_TOTAL", col("TOTAL") + col("TAX"))
)
```

---

## 3.5 Sorting

```python
from snowflake.snowpark.functions import col, desc, asc

# Ascending (default)
df.sort(col("AMOUNT").asc())
df.order_by("AMOUNT")  # asc() is default

# Descending
df.sort(col("AMOUNT").desc())

# Multiple columns
df.sort(
    col("COUNTRY").asc(),
    col("AMOUNT").desc()
)

# Top N
df.sort(col("AMOUNT").desc()).limit(10)  # Top 10 by amount
```

---

## 3.6 Limiting Results

```python
# First 10 rows
df.limit(10)

# Combined with sorting
top_customers = (df
    .group_by("CUSTOMER_ID").agg(sum("AMOUNT").alias("TOTAL"))
    .sort(col("TOTAL").desc())
    .limit(10)
)
```

---

# PART 4: JOINS & AGGREGATIONS - ADVANCED OPERATIONS 🔗

## 4.1 Understanding Joins - The Foundation

### What is a Join? (Simple Explanation)

A **join** combines data from two tables based on a relationship between them.

**Real-World Analogy:**
```
Table 1: ORDERS              Table 2: CUSTOMERS
┌──────────┬─────────────┐   ┌─────────────┬──────────┐
│ ORDER_ID │ CUSTOMER_ID │   │ CUSTOMER_ID │ NAME     │
├──────────┼─────────────┤   ├─────────────┼──────────┤
│ O001     │ C001        │   │ C001        │ Alice    │
│ O002     │ C002        │   │ C002        │ Bob      │
│ O003     │ C001        │   │ C003        │ Carol    │
└──────────┴─────────────┘   └─────────────┴──────────┘

After JOIN (combine by CUSTOMER_ID):
┌──────────┬─────────────┬──────────┐
│ ORDER_ID │ CUSTOMER_ID │ NAME     │
├──────────┼─────────────┼──────────┤
│ O001     │ C001        │ Alice    │
│ O002     │ C002        │ Bob      │
│ O003     │ C001        │ Alice    │
└──────────┴─────────────┴──────────┘
```

---

## 4.2 Types of Joins - Complete Guide

### Inner Join (Most Common)

**Definition:** Returns only rows where there's a match in BOTH tables.

```python
from snowflake.snowpark.functions import col

# Sample data
orders = session.table("ORDERS")
customers = session.table("CUSTOMERS")

# Inner join
result = orders.join(
    customers,
    orders["CUSTOMER_ID"] == customers["CUSTOMER_ID"],
    join_type="inner"  # or just "inner"
)

# Simplified syntax (when column names match)
result = orders.join(customers, "CUSTOMER_ID")  # defaults to inner
```

**Visual Example:**
```
ORDERS:                      CUSTOMERS:
┌──────┬──────────┬───────┐  ┌──────────┬────────┐
│ ID   │ CUST_ID  │ AMOUNT│  │ CUST_ID  │ NAME   │
├──────┼──────────┼───────┤  ├──────────┼────────┤
│ O1   │ C001     │ 100   │  │ C001     │ Alice  │
│ O2   │ C002     │ 200   │  │ C002     │ Bob    │
│ O3   │ C999     │ 300   │  │ C003     │ Carol  │ ← No match
└──────┴──────────┴───────┘  └──────────┴────────┘
         ↓
         ↓ INNER JOIN (only matching rows)
         ↓
RESULT:
┌──────┬──────────┬───────┬────────┐
│ ID   │ CUST_ID  │ AMOUNT│ NAME   │
├──────┼──────────┼───────┼────────┤
│ O1   │ C001     │ 100   │ Alice  │ ✅ Match
│ O2   │ C002     │ 200   │ Bob    │ ✅ Match
│      │          │       │        │ ❌ O3 excluded (C999 not in CUSTOMERS)
│      │          │       │        │ ❌ Carol excluded (C003 not in ORDERS)
└──────┴──────────┴───────┴────────┘
```

---

### Left Join (Keep All Left Table Rows)

**Definition:** Returns ALL rows from the left table, with matching rows from right table (NULL if no match).

```python
# Left join: Keep all orders, even without customer match
result = orders.join(
    customers,
    orders["CUSTOMER_ID"] == customers["CUSTOMER_ID"],
    join_type="left"  # or "left_outer"
)
```

**Visual Example:**
```
ORDERS (LEFT):               CUSTOMERS (RIGHT):
┌──────┬──────────┬───────┐  ┌──────────┬────────┐
│ ID   │ CUST_ID  │ AMOUNT│  │ CUST_ID  │ NAME   │
├──────┼──────────┼───────┤  ├──────────┼────────┤
│ O1   │ C001     │ 100   │  │ C001     │ Alice  │
│ O2   │ C002     │ 200   │  │ C002     │ Bob    │
│ O3   │ C999     │ 300   │  │ C003     │ Carol  │
└──────┴──────────┴───────┘  └──────────┴────────┘
         ↓
         ↓ LEFT JOIN (keep all left rows)
         ↓
RESULT:
┌──────┬──────────┬───────┬────────┐
│ ID   │ CUST_ID  │ AMOUNT│ NAME   │
├──────┼──────────┼───────┼────────┤
│ O1   │ C001     │ 100   │ Alice  │ ✅ Match
│ O2   │ C002     │ 200   │ Bob    │ ✅ Match
│ O3   │ C999     │ 300   │ NULL   │ ✅ Kept (no match, NAME = NULL)
└──────┴──────────┴───────┴────────┘
```

**Use Case:** Find orders without valid customers
```python
# Find orphaned orders
orphaned_orders = result.filter(col("NAME").isNull())
```

---

### Right Join (Keep All Right Table Rows)

**Definition:** Returns ALL rows from the right table, with matching rows from left table (NULL if no match).

```python
# Right join: Keep all customers, even without orders
result = orders.join(
    customers,
    orders["CUSTOMER_ID"] == customers["CUSTOMER_ID"],
    join_type="right"  # or "right_outer"
)
```

**Visual Example:**
```
ORDERS (LEFT):               CUSTOMERS (RIGHT):
┌──────┬──────────┬───────┐  ┌──────────┬────────┐
│ ID   │ CUST_ID  │ AMOUNT│  │ CUST_ID  │ NAME   │
├──────┼──────────┼───────┤  ├──────────┼────────┤
│ O1   │ C001     │ 100   │  │ C001     │ Alice  │
│ O2   │ C002     │ 200   │  │ C002     │ Bob    │
│ O3   │ C999     │ 300   │  │ C003     │ Carol  │
└──────┴──────────┴───────┘  └──────────┴────────┘
         ↓
         ↓ RIGHT JOIN (keep all right rows)
         ↓
RESULT:
┌──────┬──────────┬───────┬────────┐
│ ID   │ CUST_ID  │ AMOUNT│ NAME   │
├──────┼──────────┼───────┼────────┤
│ O1   │ C001     │ 100   │ Alice  │ ✅ Match
│ O2   │ C002     │ 200   │ Bob    │ ✅ Match
│ NULL │ C003     │ NULL  │ Carol  │ ✅ Kept (no order)
└──────┴──────────┴───────┴────────┘
```

**Use Case:** Find customers who haven't placed orders
```python
# Find inactive customers
inactive_customers = result.filter(col("ID").isNull())
```

---

### Outer Join (Keep All Rows from Both)

**Definition:** Returns ALL rows from both tables, with NULLs where there's no match.

```python
# Full outer join: Keep everything
result = orders.join(
    customers,
    orders["CUSTOMER_ID"] == customers["CUSTOMER_ID"],
    join_type="outer"  # or "full", "full_outer"
)
```

**Visual Example:**
```
ORDERS:                      CUSTOMERS:
┌──────┬──────────┬───────┐  ┌──────────┬────────┐
│ ID   │ CUST_ID  │ AMOUNT│  │ CUST_ID  │ NAME   │
├──────┼──────────┼───────┤  ├──────────┼────────┤
│ O1   │ C001     │ 100   │  │ C001     │ Alice  │
│ O2   │ C002     │ 200   │  │ C002     │ Bob    │
│ O3   │ C999     │ 300   │  │ C003     │ Carol  │
└──────┴──────────┴───────┘  └──────────┴────────┘
         ↓
         ↓ FULL OUTER JOIN (keep all rows)
         ↓
RESULT:
┌──────┬──────────┬───────┬────────┐
│ ID   │ CUST_ID  │ AMOUNT│ NAME   │
├──────┼──────────┼───────┼────────┤
│ O1   │ C001     │ 100   │ Alice  │ ✅ Match
│ O2   │ C002     │ 200   │ Bob    │ ✅ Match
│ O3   │ C999     │ 300   │ NULL   │ ✅ Order without customer
│ NULL │ C003     │ NULL  │ Carol  │ ✅ Customer without order
└──────┴──────────┴───────┴────────┘
```

---

### Cross Join (Cartesian Product)

**Definition:** Returns ALL combinations of rows from both tables (rarely used).

```python
# Cross join: Every row from left × every row from right
result = orders.cross_join(customers)
```

**Visual Example:**
```
ORDERS (2 rows):             CUSTOMERS (2 rows):
┌──────┬───────┐             ┌──────────┬────────┐
│ ID   │ AMOUNT│             │ CUST_ID  │ NAME   │
├──────┼───────┤             ├──────────┼────────┤
│ O1   │ 100   │             │ C001     │ Alice  │
│ O2   │ 200   │             │ C002     │ Bob    │
└──────┴───────┘             └──────────┴────────┘
         ↓
         ↓ CROSS JOIN (2 × 2 = 4 rows)
         ↓
RESULT:
┌──────┬───────┬──────────┬────────┐
│ ID   │ AMOUNT│ CUST_ID  │ NAME   │
├──────┼───────┼──────────┼────────┤
│ O1   │ 100   │ C001     │ Alice  │
│ O1   │ 100   │ C002     │ Bob    │
│ O2   │ 200   │ C001     │ Alice  │
│ O2   │ 200   │ C002     │ Bob    │
└──────┴───────┴──────────┴────────┘
```

**⚠️ Warning:** Cross joins create N × M rows. Use with caution!

---

## 4.3 Real-World Join Examples

### Example 1: Customer Order Summary

```python
# Tables:
# - ORDERS: ORDER_ID, CUSTOMER_ID, AMOUNT, ORDER_DATE
# - CUSTOMERS: CUSTOMER_ID, NAME, EMAIL, COUNTRY

orders = session.table("ORDERS")
customers = session.table("CUSTOMERS")

# Join and aggregate
customer_summary = (
    orders.join(customers, "CUSTOMER_ID")  # Inner join
    .group_by(
        customers["CUSTOMER_ID"],
        customers["NAME"],
        customers["COUNTRY"]
    )
    .agg(
        count("ORDER_ID").alias("NUM_ORDERS"),
        sum("AMOUNT").alias("TOTAL_SPENT"),
        max("ORDER_DATE").alias("LAST_ORDER_DATE")
    )
    .sort(col("TOTAL_SPENT").desc())
)

customer_summary.show()
```

**Output:**
```
---------------------------------------------------------------------
|"CUSTOMER_ID"|"NAME" |"COUNTRY"|"NUM_ORDERS"|"TOTAL_SPENT"|"LAST_ORDER_DATE"|
---------------------------------------------------------------------
|C001         |Alice  |USA      |15          |12500        |2024-01-15       |
|C002         |Bob    |UK       |8           |7800         |2024-01-10       |
|C003         |Carol  |Canada   |12          |6200         |2024-01-12       |
---------------------------------------------------------------------
```

---

### Example 2: Multi-Table Join

```python
# Tables:
# - ORDERS: ORDER_ID, CUSTOMER_ID, PRODUCT_ID, QUANTITY
# - CUSTOMERS: CUSTOMER_ID, NAME, SEGMENT
# - PRODUCTS: PRODUCT_ID, PRODUCT_NAME, PRICE

orders = session.table("ORDERS")
customers = session.table("CUSTOMERS")
products = session.table("PRODUCTS")

# Join all three tables
enriched_orders = (
    orders
    .join(customers, "CUSTOMER_ID")
    .join(products, "PRODUCT_ID")
    .select(
        orders["ORDER_ID"],
        customers["NAME"].alias("CUSTOMER_NAME"),
        customers["SEGMENT"],
        products["PRODUCT_NAME"],
        orders["QUANTITY"],
        products["PRICE"],
        (orders["QUANTITY"] * products["PRICE"]).alias("LINE_TOTAL")
    )
)

enriched_orders.show()
```

---

### Example 3: Self-Join (Compare Rows in Same Table)

```python
# Find customers who ordered multiple times on the same day

orders = session.table("ORDERS")

# Self-join: Join ORDERS to itself
duplicate_orders = (
    orders.alias("o1")
    .join(
        orders.alias("o2"),
        (col("o1.CUSTOMER_ID") == col("o2.CUSTOMER_ID")) &
        (col("o1.ORDER_DATE") == col("o2.ORDER_DATE")) &
        (col("o1.ORDER_ID") < col("o2.ORDER_ID"))  # Avoid duplicates
    )
    .select(
        col("o1.CUSTOMER_ID"),
        col("o1.ORDER_DATE"),
        col("o1.ORDER_ID").alias("ORDER_1"),
        col("o2.ORDER_ID").alias("ORDER_2")
    )
)
```

---

## 4.4 Aggregations - GroupBy Operations

### Simple Aggregations (No Grouping)

```python
from snowflake.snowpark.functions import sum as sum_, avg, count, max as max_, min as min_, stddev

df = session.table("RAW_ONLINE_RETAIL")

# Single aggregation
total_revenue = df.agg(sum_(col("QUANTITY") * col("PRICE"))).collect()[0][0]
print(f"Total Revenue: ${total_revenue:,.2f}")

# Multiple aggregations
summary = df.agg([
    sum_(col("QUANTITY") * col("PRICE")).alias("TOTAL_REVENUE"),
    avg(col("QUANTITY") * col("PRICE")).alias("AVG_ORDER_VALUE"),
    count(col("INVOICE").distinct()).alias("NUM_ORDERS"),
    max_(col("QUANTITY") * col("PRICE")).alias("LARGEST_ORDER"),
    min_(col("QUANTITY") * col("PRICE")).alias("SMALLEST_ORDER")
]).collect()[0]

print(f"""
Order Summary:
- Total Revenue: ${summary['TOTAL_REVENUE']:,.2f}
- Average Order: ${summary['AVG_ORDER_VALUE']:,.2f}
- Total Orders: {summary['NUM_ORDERS']:,}
- Largest Order: ${summary['LARGEST_ORDER']:,.2f}
- Smallest Order: ${summary['SMALLEST_ORDER']:,.2f}
""")
```

---

### GroupBy Aggregations (The Power Tool)

```python
from snowflake.snowpark.functions import sum as sum_, avg, count, col

df = session.table("RAW_ONLINE_RETAIL")

# Group by single column
revenue_by_country = (
    df.group_by("COUNTRY")
    .agg(
        sum_(col("QUANTITY") * col("PRICE")).alias("TOTAL_REVENUE"),
        count(col("INVOICE").distinct()).alias("NUM_ORDERS")
    )
    .sort(col("TOTAL_REVENUE").desc())
)

revenue_by_country.show()
```

**Output:**
```
-----------------------------------------------
|"COUNTRY"|"TOTAL_REVENUE"|"NUM_ORDERS"     |
-----------------------------------------------
|USA      |125000         |523              |
|UK       |87500          |412              |
|Canada   |62000          |289              |
-----------------------------------------------
```

---

### GroupBy Multiple Columns

```python
# Group by country AND customer segment
revenue_by_segment = (
    df.group_by("COUNTRY", "SEGMENT")
    .agg(
        sum("AMOUNT").alias("REVENUE"),
        count("ORDER_ID").alias("ORDERS"),
        avg("AMOUNT").alias("AVG_ORDER")
    )
    .sort("COUNTRY", col("REVENUE").desc())
)

revenue_by_segment.show()
```

**Output:**
```
--------------------------------------------------------------------
|"COUNTRY"|"SEGMENT" |"REVENUE"|"ORDERS"|"AVG_ORDER"           |
--------------------------------------------------------------------
|Canada   |Premium   |35000    |150     |233.33                |
|Canada   |Standard  |27000    |139     |194.24                |
|UK       |VIP       |45000    |180     |250.00                |
|UK       |Premium   |28500    |142     |200.70                |
|UK       |Standard  |14000    |90      |155.56                |
|USA      |VIP       |65000    |245     |265.31                |
|USA      |Premium   |42000    |178     |236.00                |
|USA      |Standard  |18000    |100     |180.00                |
--------------------------------------------------------------------
```

---

### Advanced Aggregations

```python
from snowflake.snowpark.functions import (
    sum, avg, count, stddev, variance, median,
    min, max, countDistinct
)

# Comprehensive statistics
stats = (
    df.group_by("COUNTRY")
    .agg([
        count("ORDER_ID").alias("TOTAL_ORDERS"),
        countDistinct("CUSTOMER_ID").alias("UNIQUE_CUSTOMERS"),
        sum("AMOUNT").alias("TOTAL_REVENUE"),
        avg("AMOUNT").alias("MEAN_ORDER_VALUE"),
        median("AMOUNT").alias("MEDIAN_ORDER_VALUE"),
        stddev("AMOUNT").alias("STDDEV_ORDER_VALUE"),
        min("AMOUNT").alias("MIN_ORDER"),
        max("AMOUNT").alias("MAX_ORDER")
    ])
    .sort("COUNTRY")
)

stats.show()
```

---

### Filtered Aggregations (FILTER clause)

```python
from snowflake.snowpark.functions import sum, count, when, lit

# Conditional aggregations
conditional_stats = (
    df.group_by("COUNTRY")
    .agg([
        # Total orders
        count("ORDER_ID").alias("TOTAL_ORDERS"),
        
        # Count high-value orders (>1000)
        count(when(col("AMOUNT") > 1000, lit(1))).alias("HIGH_VALUE_ORDERS"),
        
        # Sum only high-value orders
        sum(when(col("AMOUNT") > 1000, col("AMOUNT")).otherwise(lit(0))).alias("HIGH_VALUE_REVENUE"),
        
        # Average for low-value orders
        avg(when(col("AMOUNT") <= 1000, col("AMOUNT"))).alias("AVG_LOW_VALUE")
    ])
)

conditional_stats.show()
```

---

### Having Clause (Filter After Aggregation)

```python
# Find countries with >10,000 total revenue
high_revenue_countries = (
    df.group_by("COUNTRY")
    .agg(sum("AMOUNT").alias("TOTAL_REVENUE"))
    .filter(col("TOTAL_REVENUE") > 10000)  # HAVING clause
    .sort(col("TOTAL_REVENUE").desc())
)

high_revenue_countries.show()
```

**SQL Equivalent:**
```sql
SELECT COUNTRY, SUM(AMOUNT) AS TOTAL_REVENUE
FROM ORDERS
GROUP BY COUNTRY
HAVING SUM(AMOUNT) > 10000
ORDER BY TOTAL_REVENUE DESC
```

---

## 4.5 Real-World Aggregation Example: Complete RFM Feature Engineering

**Goal:** Calculate all 19 RFM features for 5,878 customers from 805,549 transactions

```python
from snowflake.snowpark.functions import (
    col, sum as sum_, count, max as max_, min as min_, avg,
    datediff, current_date, countDistinct, lit
)

# Step 1: Load and clean transaction data
transactions = session.table("RAW_ONLINE_RETAIL")

df_clean = (
    transactions
    # Exclude cancellations and invalid data
    .filter(~col("INVOICE").startswith("C"))
    .filter(col("QUANTITY") > 0)
    .filter(col("PRICE") > 0)
    .filter(col("CUSTOMER_ID").isNotNull())
    .filter(col("CUSTOMER_ID") != "")
    # Calculate revenue per transaction line
    .with_column("REVENUE", col("QUANTITY") * col("PRICE"))
)

print(f"Clean transactions: {df_clean.count():,}")  # 392,669 rows

# Step 2: Aggregate to customer level (19 features)
rfm_features = (
    df_clean
    .group_by("CUSTOMER_ID")
    .agg([
        # === CORE RFM METRICS ===
        # Recency: Days since last purchase (lower is better)
        datediff("day", max(col("INVOICE_DATE")), current_date()).alias("RECENCY"),
        
        # Frequency: Number of unique orders (higher is better)
        countDistinct("INVOICE").alias("FREQUENCY"),
        
        # Monetary: Total revenue (higher is better)
        sum_("REVENUE").alias("MONETARY"),
        
        # === DERIVED FEATURES (16 additional) ===
        # Order value statistics
        avg("REVENUE").alias("AVG_ORDER_VALUE"),
        max_("REVENUE").alias("MAX_ORDER_VALUE"),
        min_("REVENUE").alias("MIN_ORDER_VALUE"),
        
        # Item statistics
        sum_("QUANTITY").alias("TOTAL_ITEMS_PURCHASED"),
        avg("QUANTITY").alias("AVG_ITEMS_PER_ORDER"),
        countDistinct("STOCK_CODE").alias("UNIQUE_PRODUCTS"),
        
        # Temporal features
        datediff("day", min(col("INVOICE_DATE")), max(col("INVOICE_DATE"))).alias("CUSTOMER_LIFETIME_DAYS"),
        
        # Geographic
        max_("COUNTRY").alias("PRIMARY_COUNTRY")  # Most frequent country
    ])
)

# Step 3: Calculate additional derived features
rfm_features = (
    rfm_features
    # Average days between purchases
    .with_column(
        "AVG_DAYS_BETWEEN_PURCHASES",
        col("CUSTOMER_LIFETIME_DAYS") / col("FREQUENCY")
    )
    # Revenue per day
    .with_column(
        "REVENUE_PER_DAY",
        col("MONETARY") / col("CUSTOMER_LIFETIME_DAYS")
    )
    # Purchase frequency per month
    .with_column(
        "PURCHASE_FREQUENCY_PER_MONTH",
        (col("FREQUENCY") / col("CUSTOMER_LIFETIME_DAYS")) * 30
    )
    # Average price per item
    .with_column(
        "AVG_PRICE_PER_ITEM",
        col("MONETARY") / col("TOTAL_ITEMS_PURCHASED")
    )
    # Revenue per transaction
    .with_column(
        "REVENUE_PER_TRANSACTION",
        col("MONETARY") / col("FREQUENCY")
    )
    # Max items in single order
    .with_column(
        "MAX_ITEMS_IN_ORDER",
        col("TOTAL_ITEMS_PURCHASED") / col("FREQUENCY")  # Approximation
    )
)

# Step 4: Add RFM scores using ntile (1-5 scale)
from snowflake.snowpark.window import Window
from snowflake.snowpark.functions import ntile

window_r = Window.order_by(col("RECENCY").asc())   # Lower recency = better (score 5)
window_f = Window.order_by(col("FREQUENCY").desc()) # Higher frequency = better (score 5)
window_m = Window.order_by(col("MONETARY").desc())  # Higher monetary = better (score 5)

rfm_features = (
    rfm_features
    .with_column("R_SCORE", 6 - ntile(5).over(window_r))  # Invert so lower recency = higher score
    .with_column("F_SCORE", ntile(5).over(window_f))
    .with_column("M_SCORE", ntile(5).over(window_m))
    .with_column(
        "RFM_SCORE",
        col("R_SCORE") + col("F_SCORE") + col("M_SCORE")  # Combined score 3-15
    )
)

# Step 5: Save to Snowflake table
rfm_features.write.mode("overwrite").save_as_table("RFM_FEATURES")

print(f"✅ RFM features computed for {rfm_features.count():,} customers")  # 5,878 customers
print(f"✅ Total features: 19 (3 core RFM + 16 derived)")

# Step 6: Validate results
summary = rfm_features.select([
    count("CUSTOMER_ID").alias("TOTAL_CUSTOMERS"),
    avg("RECENCY").alias("AVG_RECENCY_DAYS"),
    avg("FREQUENCY").alias("AVG_FREQUENCY"),
    avg("MONETARY").alias("AVG_MONETARY"),
    sum_("MONETARY").alias("TOTAL_REVENUE")
]).collect()[0]

print(f"""
RFM Summary Statistics:
- Total Customers: {summary['TOTAL_CUSTOMERS']:,}
- Average Recency: {summary['AVG_RECENCY_DAYS']:.1f} days
- Average Frequency: {summary['AVG_FREQUENCY']:.1f} orders
- Average Monetary: ${summary['AVG_MONETARY']:,.2f}
- Total Revenue: ${summary['TOTAL_REVENUE']:,.2f}
""")

# Step 7: Preview top customers
print("\nTop 10 Customers by RFM Score:")
rfm_features.sort(col("RFM_SCORE").desc()).show(10)
```

**Expected Output:**
```
✅ RFM features computed for 5,878 customers
✅ Total features: 19 (3 core RFM + 16 derived)

RFM Summary Statistics:
- Total Customers: 5,878
- Average Recency: 91.3 days
- Average Frequency: 4.2 orders
- Average Monetary: $1,898.46
- Total Revenue: $11,157,896.00

Top 10 Customers by RFM Score:
---------------------------------------------------------------------------------
|"CUSTOMER_ID"|"RECENCY"|"FREQUENCY"|"MONETARY"|"RFM_SCORE"|...
---------------------------------------------------------------------------------
|14646        |2         |217        |279489.02 |15         |  ← VIP customer
|18102        |5         |185        |256438.49 |15         |
|17450        |8         |152        |187482.17 |14         |
|...          |...       |...        |...       |...        |
---------------------------------------------------------------------------------
```

**Performance Notes:**
- ⚡ Execution time: ~12 seconds on XS warehouse (128 CPUs)
- 📊 Data processed: 805,549 rows → 5,878 customers
- 💾 Output size: 5,878 rows × 19 columns ≈ 112 KB
- 💰 Cost: ~$0.003 per execution
```

---

# PART 5: WINDOW FUNCTIONS - THE GAME CHANGER 🪟

## 5.1 What are Window Functions? (Critical Concept)

### The Problem They Solve

**Scenario:** You want to calculate the **rank** of each customer by revenue, but you also want to keep all the detail rows (not collapse with GROUP BY).

**❌ GROUP BY doesn't work:**
```python
# This loses detail!
df.group_by("CUSTOMER_ID").agg(sum("REVENUE"))
# Result: 1 row per customer (collapsed)
```

**✅ Window Functions work:**
```python
from snowflake.snowpark.window import Window
from snowflake.snowpark.functions import row_number

window = Window.partition_by("COUNTRY").order_by(col("REVENUE").desc())

df.with_column("RANK", row_number().over(window))
# Result: All original rows + new RANK column!
```

---

### Window Function Anatomy

```python
from snowflake.snowpark.window import Window
from snowflake.snowpark.functions import row_number, col

# Define window specification
window_spec = (
    Window
    .partition_by("COUNTRY")        # Group by (optional)
    .order_by(col("REVENUE").desc()) # Sort within group
    .rows_between(                   # Frame clause (optional)
        Window.UNBOUNDED_PRECEDING,
        Window.CURRENT_ROW
    )
)

# Apply window function
df.with_column("RANK", row_number().over(window_spec))
```

**Parts:**
1. **PARTITION BY**: Divide data into groups (like GROUP BY)
2. **ORDER BY**: Sort within each partition
3. **FRAME**: Define range of rows for calculation (optional)
4. **Function**: The calculation to perform (rank, sum, avg, etc.)

---

### Visual Example

```
Original Data:
┌──────────┬─────────┬─────────┐
│ CUSTOMER │ COUNTRY │ REVENUE │
├──────────┼─────────┼─────────┤
│ Alice    │ USA     │ 5000    │
│ Bob      │ USA     │ 3000    │
│ Carol    │ UK      │ 4000    │
│ Dave     │ UK      │ 2000    │
│ Eve      │ USA     │ 7000    │
└──────────┴─────────┴─────────┘

After Window Function (rank within country):
window = Window.partition_by("COUNTRY").order_by(col("REVENUE").desc())

┌──────────┬─────────┬─────────┬──────┐
│ CUSTOMER │ COUNTRY │ REVENUE │ RANK │
├──────────┼─────────┼─────────┼──────┤
│ Eve      │ USA     │ 7000    │ 1    │ ← Ranked within USA
│ Alice    │ USA     │ 5000    │ 2    │
│ Bob      │ USA     │ 3000    │ 3    │
│ Carol    │ UK      │ 4000    │ 1    │ ← Ranked within UK
│ Dave     │ UK      │ 2000    │ 2    │
└──────────┴─────────┴─────────┴──────┘

✅ All rows preserved!
✅ Ranking calculated within each country!
```

---

## 5.2 Ranking Functions

### row_number() - Sequential Numbers

```python
from snowflake.snowpark.window import Window
from snowflake.snowpark.functions import row_number, col

# Rank customers by revenue (globally)
window = Window.order_by(col("REVENUE").desc())

df_ranked = df.with_column("ROW_NUM", row_number().over(window))

df_ranked.show()
```

**Output:**
```
---------------------------------------------
|"CUSTOMER"|"REVENUE"|"ROW_NUM"           |
---------------------------------------------
|Eve       |7000     |1                   |
|Alice     |5000     |2                   |
|Carol     |4000     |3                   |
|Bob       |3000     |4                   |
|Dave      |2000     |5                   |
---------------------------------------------
```

**Use Case:** Assign unique sequential IDs

---

### rank() - With Gaps for Ties

```python
from snowflake.snowpark.functions import rank

window = Window.order_by(col("REVENUE").desc())

df_ranked = df.with_column("RANK", rank().over(window))
```

**Output (with ties):**
```
---------------------------------------------
|"CUSTOMER"|"REVENUE"|"RANK"              |
---------------------------------------------
|Eve       |7000     |1                   |
|Alice     |5000     |2                   |
|Carol     |5000     |2    ← Tie!         |
|Bob       |3000     |4    ← Skipped 3!   |
|Dave      |2000     |5                   |
---------------------------------------------
```

**Behavior:** Ties get same rank, next rank is skipped (1, 2, 2, 4, 5)

---

### dense_rank() - No Gaps for Ties

```python
from snowflake.snowpark.functions import dense_rank

window = Window.order_by(col("REVENUE").desc())

df_ranked = df.with_column("DENSE_RANK", dense_rank().over(window))
```

**Output (with ties):**
```
---------------------------------------------
|"CUSTOMER"|"REVENUE"|"DENSE_RANK"        |
---------------------------------------------
|Eve       |7000     |1                   |
|Alice     |5000     |2                   |
|Carol     |5000     |2    ← Tie!         |
|Bob       |3000     |3    ← No skip!     |
|Dave      |2000     |4                   |
---------------------------------------------
```

**Behavior:** Ties get same rank, next rank continues (1, 2, 2, 3, 4)

---

### ntile() - Divide into Buckets (Quintiles)

```python
from snowflake.snowpark.functions import ntile

# Divide customers into 5 groups (quintiles) by revenue
window = Window.order_by(col("REVENUE").asc())

df_scored = df.with_column("QUINTILE", ntile(5).over(window))
```

**Output:**
```
---------------------------------------------
|"CUSTOMER"|"REVENUE"|"QUINTILE"          |
---------------------------------------------
|Dave      |2000     |1    ← Bottom 20%   |
|Bob       |3000     |2                   |
|Carol     |4000     |3    ← Middle       |
|Alice     |5000     |4                   |
|Eve       |7000     |5    ← Top 20%      |
---------------------------------------------
```

**Use Case:** Create RFM scores (1-5 scale)

```python
# RFM Scoring
window_r = Window.order_by(col("RECENCY").asc())   # Lower is better
window_f = Window.order_by(col("FREQUENCY").desc()) # Higher is better
window_m = Window.order_by(col("MONETARY").desc())  # Higher is better

df_rfm_scored = (
    df_rfm
    .with_column("R_SCORE", ntile(5).over(window_r))
    .with_column("F_SCORE", ntile(5).over(window_f))
    .with_column("M_SCORE", ntile(5).over(window_m))
    .with_column(
        "RFM_SCORE",
        col("R_SCORE") + col("F_SCORE") + col("M_SCORE")
    )
)
```

---

## 5.3 Offset Functions (Compare to Other Rows)

### lag() - Previous Row Value

```python
from snowflake.snowpark.functions import lag, datediff

# Calculate days since previous purchase
window = Window.partition_by("CUSTOMER_ID").order_by("PURCHASE_DATE")

df_with_lag = df.with_column(
    "PREV_PURCHASE_DATE",
    lag("PURCHASE_DATE", 1).over(window)
)

df_with_lag = df_with_lag.with_column(
    "DAYS_SINCE_PREV",
    datediff("day", col("PREV_PURCHASE_DATE"), col("PURCHASE_DATE"))
)

df_with_lag.show()
```

**Output:**
```
---------------------------------------------------------------------------
|"CUSTOMER"|"PURCHASE_DATE"|"PREV_PURCHASE_DATE"|"DAYS_SINCE_PREV"     |
---------------------------------------------------------------------------
|Alice     |2024-01-01     |NULL                |NULL                  |
|Alice     |2024-01-15     |2024-01-01          |14                    |
|Alice     |2024-02-01     |2024-01-15          |17                    |
|Bob       |2024-01-10     |NULL                |NULL                  |
|Bob       |2024-01-25     |2024-01-10          |15                    |
---------------------------------------------------------------------------
```

**Use Case:** Calculate time between events

---

### lead() - Next Row Value

```python
from snowflake.snowpark.functions import lead

# Look ahead to next purchase
window = Window.partition_by("CUSTOMER_ID").order_by("PURCHASE_DATE")

df_with_lead = df.with_column(
    "NEXT_PURCHASE_DATE",
    lead("PURCHASE_DATE", 1).over(window)
)
```

---

### first_value() and last_value()

```python
from snowflake.snowpark.functions import first_value, last_value

window = Window.partition_by("CUSTOMER_ID").order_by("PURCHASE_DATE")

df_with_bounds = (
    df
    .with_column("FIRST_PURCHASE", first_value("PURCHASE_DATE").over(window))
    .with_column("LAST_PURCHASE", last_value("PURCHASE_DATE").over(window))
)
```

---

## 5.4 Aggregate Window Functions

### Running Total

```python
from snowflake.snowpark.functions import sum as sum_

# Define cumulative window (from start to current row)
window_running = (
    Window
    .partition_by("CUSTOMER_ID")
    .order_by("PURCHASE_DATE")
    .rows_between(Window.UNBOUNDED_PRECEDING, Window.CURRENT_ROW)
)

df_with_running_total = df.with_column(
    "RUNNING_TOTAL",
    sum_(col("AMOUNT")).over(window_running)
)

df_with_running_total.show()
```

**Output:**
```
---------------------------------------------------------------
|"CUSTOMER"|"PURCHASE_DATE"|"AMOUNT"|"RUNNING_TOTAL"        |
---------------------------------------------------------------
|Alice     |2024-01-01     |100     |100                    |
|Alice     |2024-01-15     |200     |300    ← 100+200       |
|Alice     |2024-02-01     |150     |450    ← 100+200+150   |
|Bob       |2024-01-10     |500     |500                    |
|Bob       |2024-01-25     |300     |800    ← 500+300       |
---------------------------------------------------------------
```

---

### Moving Average (Last 3 Orders)

```python
from snowflake.snowpark.functions import avg

# Define moving window (last 3 rows including current)
window_moving = (
    Window
    .partition_by("CUSTOMER_ID")
    .order_by("PURCHASE_DATE")
    .rows_between(-2, Window.CURRENT_ROW)  # 2 rows before + current
)

df_with_ma = df.with_column(
    "MOVING_AVG_3",
    avg(col("AMOUNT")).over(window_moving)
)
```

**Output:**
```
---------------------------------------------------------------
|"PURCHASE_DATE"|"AMOUNT"|"MOVING_AVG_3"                    |
---------------------------------------------------------------
|2024-01-01     |100     |100.00      ← Only 1 value        |
|2024-01-15     |200     |150.00      ← (100+200)/2        |
|2024-02-01     |150     |150.00      ← (100+200+150)/3    |
|2024-02-15     |300     |216.67      ← (200+150+300)/3    |
---------------------------------------------------------------
```

---

## 5.5 Real-World Example: Complete RFM with Window Functions

```python
from snowflake.snowpark.window import Window
from snowflake.snowpark.functions import (
    col, sum as sum_, count, max as max_, min as min_, avg,
    datediff, current_date, ntile, lag, when, lit
)

# Load transactions
df_raw = session.table("TRANSACTIONS")

# Clean data
df_clean = df_raw.filter(
    (col("CUSTOMER_ID").isNotNull()) &
    (col("QUANTITY") > 0) &
    (col("PRICE") > 0)
).with_column("REVENUE", col("QUANTITY") * col("PRICE"))

# Step 1: Base RFM aggregations
df_rfm = (
    df_clean
    .group_by("CUSTOMER_ID")
    .agg([
        datediff("day", max("TRANSACTION_DATE"), current_date()).alias("RECENCY"),
        count(col("INVOICE_ID").distinct()).alias("FREQUENCY"),
        sum_("REVENUE").alias("MONETARY"),
        avg("REVENUE").alias("AVG_ORDER_VALUE"),
        max_("REVENUE").alias("MAX_ORDER_VALUE"),
        sum_("QUANTITY").alias("TOTAL_ITEMS")
    ])
)

# Step 2: Create RFM scores with ntile (window function!)
window_r = Window.order_by(col("RECENCY").asc())
window_f = Window.order_by(col("FREQUENCY").desc())
window_m = Window.order_by(col("MONETARY").desc())

df_rfm_scored = (
    df_rfm
    .with_column("R_SCORE", ntile(5).over(window_r))
    .with_column("F_SCORE", ntile(5).over(window_f))
    .with_column("M_SCORE", ntile(5).over(window_m))
    .with_column(
        "RFM_SCORE",
        col("R_SCORE") + col("F_SCORE") + col("M_SCORE")
    )
)

# Step 3: Calculate percentile ranks (advanced!)
from snowflake.snowpark.functions import percent_rank

window_percentile = Window.order_by(col("MONETARY").desc())

df_rfm_final = df_rfm_scored.with_column(
    "REVENUE_PERCENTILE",
    percent_rank().over(window_percentile)
)

# Step 4: Create customer segments
df_rfm_final = df_rfm_final.with_column(
    "SEGMENT",
    when(col("RFM_SCORE") >= 13, lit("Champions"))
    .when(col("RFM_SCORE") >= 10, lit("Loyal"))
    .when(col("RFM_SCORE") >= 7, lit("Potential"))
    .when(col("RFM_SCORE") >= 4, lit("At Risk"))
    .otherwise(lit("Lost"))
)

# Save results
df_rfm_final.write.mode("overwrite").save_as_table("CUSTOMER_RFM_COMPLETE")
print(f"✅ RFM analysis complete: {df_rfm_final.count():,} customers")
```

---

## 5.6 Window Function Summary Table

| Function | Type | Use Case | Example |
|----------|------|----------|---------|
| **row_number()** | Rank | Sequential numbering | Top N per group |
| **rank()** | Rank | Ranking with gaps | Competition leaderboard |
| **dense_rank()** | Rank | Ranking no gaps | Grade distribution |
| **ntile(n)** | Rank | Divide into buckets | RFM scoring (quintiles) |
| **lag()** | Offset | Previous row value | Time since last event |
| **lead()** | Offset | Next row value | Time to next event |
| **first_value()** | Offset | First in partition | First purchase date |
| **last_value()** | Offset | Last in partition | Most recent order |
| **sum()** | Aggregate | Running total | Cumulative revenue |
| **avg()** | Aggregate | Moving average | 7-day avg sales |
| **count()** | Aggregate | Running count | Order sequence |

---


# PART 6: MACHINE LEARNING WITH SNOWPARK ML 🤖

## 6.1 What is Snowpark ML? (Foundation)

### Simple Definition

**Snowpark ML** is Snowflake's library for training, deploying, and managing **machine learning models** directly inside Snowflake. No need to export data to external ML platforms!

**Key Principle:** 
```
Traditional ML Pipeline:
Snowflake → Export Data → Python/Jupyter → Train Model → Deploy Separately → Import Predictions
❌ Slow, risky, complex

Snowpark ML Pipeline:
Snowflake → Train Model (in Snowflake) → Deploy (in Snowflake) → Predict (in Snowflake)
✅ Fast, secure, simple
```

---

### What Snowpark ML Includes

| Component | Purpose | Example |
|-----------|---------|---------|
| **Modeling** | Train ML models (sklearn, XGBoost, LightGBM) | `XGBClassifier()` |
| **Preprocessing** | Feature engineering (scaling, encoding) | `StandardScaler()`, `OneHotEncoder()` |
| **Model Registry** | Version control for models | Save/load models with metadata |
| **Feature Store** | Centralized feature management | Share features across projects |
| **Model Operations** | Batch/real-time inference | Stored procedures for predictions |

---

### Architecture: Where Models Run

```
┌─────────────────────────────────────────────────────────────┐
│  YOUR LAPTOP (Client)                                       │
│                                                              │
│  from snowflake.ml.modeling.xgboost import XGBClassifier   │
│                                                              │
│  model = XGBClassifier(n_estimators=100)                    │
│  model.fit(df_train, feature_cols, target_col)             │
│         ↓                                                    │
│  [Snowpark translates to server-side training]              │
└─────────────────────────────┬───────────────────────────────┘
                              │
                              │ Training code sent to Snowflake
                              ▼
┌─────────────────────────────────────────────────────────────┐
│  SNOWFLAKE WAREHOUSE (Server)                               │
│                                                              │
│  ┌────────────────────────────────────────────────────┐    │
│  │  1. Load training data (stays in Snowflake!)      │    │
│  │  2. Train XGBoost model (distributed compute)     │    │
│  │  3. Return trained model object                   │    │
│  └────────────────────────────────────────────────────┘    │
│                                                              │
│  ✅ Data never leaves Snowflake!                            │
│  ✅ Training uses warehouse compute (scales to 1000s CPUs)  │
└─────────────────────────────┬───────────────────────────────┘
                              │
                              │ Trained model returned
                              ▼
┌─────────────────────────────────────────────────────────────┐
│  YOUR LAPTOP                                                │
│                                                              │
│  model.predict(df_test, feature_cols)  ← Use model         │
│  model.save("my_model")  ← Save to registry                │
└─────────────────────────────────────────────────────────────┘
```

---

## 6.2 Machine Learning Problem: Customer Churn Prediction

### Business Problem

**Scenario:** You run an e-commerce business with **5,878 customers** (your actual RAW_ONLINE_RETAIL dataset). Some customers stop buying (churn). You want to:
1. **Predict** which customers will churn
2. **Prevent** churn with targeted retention campaigns
3. **Maximize** ROI by focusing on high-risk customers

### ML Solution Design

**Problem Type:** Binary Classification
- **Target:** CHURNED (1 = churned, 0 = active)
- **Features:** RFM + behavioral metrics (**19 features** in your project)
- **Algorithm:** XGBoost (Gradient Boosting)
- **Class Distribution:** 1,140 churned / 4,738 active (19.4% churn rate)

**Why XGBoost?**
- ✅ Handles imbalanced data (19% churn rate)
- ✅ Works with tabular data (RFM features)
- ✅ Fast training and prediction
- ✅ Provides feature importance
- ✅ Widely used in industry

---

### ML Pipeline Overview

```
┌─────────────────────────────────────────────────────────────┐
│  STEP 1: DATA PREPARATION                                   │
│  Raw Transactions → Clean → Aggregate → RFM Features        │
└─────────────────────────────┬───────────────────────────────┘
                              ↓
┌─────────────────────────────────────────────────────────────┐
│  STEP 2: FEATURE ENGINEERING                                │
│  Compute: RECENCY, FREQUENCY, MONETARY + 16 more features   │
└─────────────────────────────┬───────────────────────────────┘
                              ↓
┌─────────────────────────────────────────────────────────────┐
│  STEP 3: LABEL CREATION                                     │
│  Business Rule: RECENCY > 90 days → CHURNED = 1            │
└─────────────────────────────┬───────────────────────────────┘
                              ↓
┌─────────────────────────────────────────────────────────────┐
│  STEP 4: TRAIN/TEST SPLIT                                   │
│  75% training (4,611 samples) | 25% test (1,267 samples)   │
└─────────────────────────────┬───────────────────────────────┘
                              ↓
┌─────────────────────────────────────────────────────────────┐
│  STEP 5: MODEL TRAINING                                     │
│  XGBoost with hyperparameters (n_estimators, max_depth)    │
└─────────────────────────────┬───────────────────────────────┘
                              ↓
┌─────────────────────────────────────────────────────────────┐
│  STEP 6: MODEL EVALUATION                                   │
│  Metrics: Accuracy, Precision, Recall, F1, ROC-AUC         │
└─────────────────────────────┬───────────────────────────────┘
                              ↓
┌─────────────────────────────────────────────────────────────┐
│  STEP 7: MODEL REGISTRY                                     │
│  Save model with version (v1.4.0) and metadata             │
└─────────────────────────────┬───────────────────────────────┘
                              ↓
┌─────────────────────────────────────────────────────────────┐
│  STEP 8: PRODUCTION DEPLOYMENT                              │
│  Batch predictions, scheduled retraining, monitoring        │
└─────────────────────────────────────────────────────────────┘
```

---

## 6.3 Feature Engineering for ML (Deep Dive)

### RFM Features - The Foundation

**RFM Analysis** is the cornerstone of customer behavior modeling:

| Feature | Formula | Business Meaning | ML Value |
|---------|---------|------------------|----------|
| **RECENCY** | Days since last purchase | How recently active? | Strong predictor of churn |
| **FREQUENCY** | Number of orders | How often do they buy? | Loyalty indicator |
| **MONETARY** | Total revenue | How valuable are they? | Customer lifetime value |

### Extended Feature Set (26 Features Total)

```python
from snowflake.snowpark.functions import (
    col, sum as sum_, count, max as max_, min as min_, avg,
    datediff, current_date, countDistinct, when, lit
)

# Load clean transaction data
df_transactions = session.table("TRANSACTIONS")

# Feature engineering aggregation
df_features = (
    df_transactions
    .filter(
        (col("CUSTOMER_ID").isNotNull()) &
        (col("QUANTITY") > 0) &
        (col("PRICE") > 0)
    )
    .with_column("REVENUE", col("QUANTITY") * col("PRICE"))
    .group_by("CUSTOMER_ID")
    .agg([
        # ═══════════════════════════════════════════════════
        # CORE RFM METRICS
        # ═══════════════════════════════════════════════════
        datediff("day", max("INVOICE_DATE"), current_date()).alias("RECENCY"),
        count(col("INVOICE").distinct()).alias("FREQUENCY"),
        sum_("REVENUE").alias("MONETARY"),
        
        # ═══════════════════════════════════════════════════
        # ORDER VALUE METRICS
        # ═══════════════════════════════════════════════════
        avg("REVENUE").alias("AVG_ORDER_VALUE"),
        max_("REVENUE").alias("MAX_ORDER_VALUE"),
        min_("REVENUE").alias("MIN_ORDER_VALUE"),
        
        # ═══════════════════════════════════════════════════
        # QUANTITY METRICS
        # ═══════════════════════════════════════════════════
        sum_("QUANTITY").alias("TOTAL_ITEMS_PURCHASED"),
        avg("QUANTITY").alias("AVG_ITEMS_PER_ORDER"),
        max_("QUANTITY").alias("MAX_ITEMS_IN_ORDER"),
        
        # ═══════════════════════════════════════════════════
        # DIVERSITY METRICS
        # ═══════════════════════════════════════════════════
        countDistinct("STOCK_CODE").alias("UNIQUE_PRODUCTS"),
        countDistinct("DESCRIPTION").alias("UNIQUE_PRODUCT_DESCRIPTIONS"),
        
        # ═══════════════════════════════════════════════════
        # TEMPORAL METRICS
        # ═══════════════════════════════════════════════════
        min_("INVOICE_DATE").alias("FIRST_PURCHASE_DATE"),
        max_("INVOICE_DATE").alias("LAST_PURCHASE_DATE"),
        count("INVOICE_DATE").alias("TOTAL_TRANSACTIONS"),
        
        # ═══════════════════════════════════════════════════
        # PRICE METRICS
        # ═══════════════════════════════════════════════════
        avg("PRICE").alias("AVG_PRICE_PER_ITEM"),
        max_("PRICE").alias("MAX_PRICE_PAID"),
        min_("PRICE").alias("MIN_PRICE_PAID")
    ])
)
```

---

### Derived Features (Computed from Base Features)

```python
# Add derived features
df_features = df_features.with_columns([
    "AVG_ITEMS_PER_ORDER",
    "REVENUE_PER_TRANSACTION",
    "CUSTOMER_LIFETIME_DAYS",
    "AVG_DAYS_BETWEEN_PURCHASES",
    "REVENUE_PER_DAY",
    "PURCHASE_FREQUENCY_PER_MONTH"
], [
    # Average items per transaction
    col("TOTAL_ITEMS_PURCHASED") / col("FREQUENCY"),
    
    # Revenue per transaction
    col("MONETARY") / col("FREQUENCY"),
    
    # Days between first and last purchase
    datediff("day", col("FIRST_PURCHASE_DATE"), col("LAST_PURCHASE_DATE")),
    
    # Average days between purchases
    datediff("day", col("FIRST_PURCHASE_DATE"), col("LAST_PURCHASE_DATE")) / 
    (col("FREQUENCY") - 1),
    
    # Revenue per day active
    when(
        datediff("day", col("FIRST_PURCHASE_DATE"), col("LAST_PURCHASE_DATE")) > 0,
        col("MONETARY") / datediff("day", col("FIRST_PURCHASE_DATE"), col("LAST_PURCHASE_DATE"))
    ).otherwise(lit(0)),
    
    # Purchase frequency (orders per month)
    when(
        datediff("day", col("FIRST_PURCHASE_DATE"), col("LAST_PURCHASE_DATE")) > 0,
        col("FREQUENCY") / (datediff("day", col("FIRST_PURCHASE_DATE"), col("LAST_PURCHASE_DATE")) / 30.0)
    ).otherwise(lit(0))
])

# Save feature table
df_features.write.mode("overwrite").save_as_table("RFM_FEATURES")
print(f"✅ Features created: {df_features.count():,} customers")
```

---

### Feature Table Schema

```
RFM_FEATURES Table Schema:
┌──────────────────────────────┬──────────┬─────────────────────────┐
│ COLUMN_NAME                  │ TYPE     │ DESCRIPTION             │
├──────────────────────────────┼──────────┼─────────────────────────┤
│ CUSTOMER_ID                  │ STRING   │ Unique customer ID      │
│ RECENCY                      │ INTEGER  │ Days since last order   │
│ FREQUENCY                    │ INTEGER  │ Total orders            │
│ MONETARY                     │ DECIMAL  │ Total revenue           │
│ AVG_ORDER_VALUE              │ DECIMAL  │ Average order value     │
│ MAX_ORDER_VALUE              │ DECIMAL  │ Highest order value     │
│ MIN_ORDER_VALUE              │ DECIMAL  │ Lowest order value      │
│ TOTAL_ITEMS_PURCHASED        │ INTEGER  │ Total items bought      │
│ AVG_ITEMS_PER_ORDER          │ DECIMAL  │ Avg items per order     │
│ MAX_ITEMS_IN_ORDER           │ INTEGER  │ Max items in 1 order    │
│ UNIQUE_PRODUCTS              │ INTEGER  │ Unique SKUs purchased   │
│ UNIQUE_PRODUCT_DESCRIPTIONS  │ INTEGER  │ Unique product names    │
│ FIRST_PURCHASE_DATE          │ DATE     │ First order date        │
│ LAST_PURCHASE_DATE           │ DATE     │ Last order date         │
│ TOTAL_TRANSACTIONS           │ INTEGER  │ Total transaction count │
│ AVG_PRICE_PER_ITEM           │ DECIMAL  │ Avg price per item      │
│ MAX_PRICE_PAID               │ DECIMAL  │ Highest price paid      │
│ MIN_PRICE_PAID               │ DECIMAL  │ Lowest price paid       │
│ CUSTOMER_LIFETIME_DAYS       │ INTEGER  │ Days from 1st to last   │
│ AVG_DAYS_BETWEEN_PURCHASES   │ DECIMAL  │ Days between orders     │
│ REVENUE_PER_DAY              │ DECIMAL  │ Revenue per active day  │
│ PURCHASE_FREQUENCY_PER_MONTH │ DECIMAL  │ Orders per month        │
│ R_SCORE                      │ INTEGER  │ Recency quintile (1-5)  │
│ F_SCORE                      │ INTEGER  │ Frequency quintile      │
│ M_SCORE                      │ INTEGER  │ Monetary quintile       │
│ RFM_SCORE                    │ INTEGER  │ Combined RFM (3-15)     │
└──────────────────────────────┴──────────┴─────────────────────────┘

Total: 26 features for 5,878 customers
```

---

## 6.4 Creating Churn Labels (Target Variable)

### Business Rule Definition

**Churn Definition:** A customer has churned if they haven't purchased in **90+ days**.

```python
from snowflake.snowpark.functions import when, lit, col

# Load features
df_features = session.table("RFM_FEATURES")

# Create churn label (simple rule)
df_with_labels = df_features.with_column(
    "CHURNED",
    when(col("RECENCY") > 90, lit(1)).otherwise(lit(0))
)

# Save labeled dataset
df_with_labels.write.mode("overwrite").save_as_table("CHURN_LABELS")

# Check class distribution
churn_distribution = (
    df_with_labels
    .group_by("CHURNED")
    .agg(count("CUSTOMER_ID").alias("COUNT"))
    .sort("CHURNED")
)

churn_distribution.show()
```

**Output:**
```
---------------------------
|"CHURNED"  |"COUNT"     |
---------------------------
|0          |4738        | ← Active (80.6%)
|1          |1140        | ← Churned (19.4%)
---------------------------

Churn Rate: 19.4% (industry typical: 15-25%)
✅ Your actual project data!
```

---

### Advanced: Behavioral Churn Labels

```python
# More sophisticated churn definition
df_advanced_labels = df_features.with_column(
    "CHURNED",
    when(
        # High recency AND low frequency
        (col("RECENCY") > 90) & (col("FREQUENCY") <= 2),
        lit(1)
    )
    .when(
        # High recency AND low monetary
        (col("RECENCY") > 90) & (col("MONETARY") < 100),
        lit(1)
    )
    .when(
        # Very high recency (definite churn)
        col("RECENCY") > 180,
        lit(1)
    )
    .when(
        # Declining purchase frequency
        (col("RECENCY") > 60) & 
        (col("AVG_DAYS_BETWEEN_PURCHASES") > 45),
        lit(1)
    )
    .otherwise(lit(0))  # Active
)
```

---

## 6.5 Model Training with Snowpark ML (Step-by-Step)

### Step 1: Prepare Training Data

```python
from snowflake.snowpark import Session
from snowflake.snowpark.functions import col

# Create session
session = Session.builder.configs(connection_params).create()

# Load labeled dataset
df_labeled = session.table("CHURN_LABELS")

# Define features and target
feature_cols = [
    "RECENCY",
    "FREQUENCY",
    "MONETARY",
    "AVG_ORDER_VALUE",
    "MAX_ORDER_VALUE",
    "TOTAL_ITEMS_PURCHASED",
    "AVG_ITEMS_PER_ORDER",
    "UNIQUE_PRODUCTS",
    "CUSTOMER_LIFETIME_DAYS",
    "AVG_DAYS_BETWEEN_PURCHASES",
    "REVENUE_PER_DAY",
    "PURCHASE_FREQUENCY_PER_MONTH",
    "AVG_PRICE_PER_ITEM",
    "R_SCORE",
    "F_SCORE",
    "M_SCORE",
    "RFM_SCORE",
    "REVENUE_PER_TRANSACTION",
    "MAX_ITEMS_IN_ORDER"
]

target_col = "CHURNED"

# Filter out rows with nulls (important!)
df_clean = df_labeled.dropna(subset=feature_cols + [target_col])

print(f"Clean dataset: {df_clean.count():,} rows")  # Your project: 5,878 customers
print(f"Features: {len(feature_cols)}")  # Your project: 19 features
print(f"Target: {target_col}")  # CHURNED (0 or 1)
```

---

### Step 2: Train/Test Split

```python
# Split data (75% train, 25% test)
# Snowpark doesn't have built-in train_test_split, so we use sampling

# Method 1: Random sampling with seed
df_train = df_clean.sample(fraction=0.75, seed=42)
df_test = df_clean.subtract(df_train)  # Remaining 25%

# Method 2: Create split column (better for reproducibility)
from snowflake.snowpark.functions import uniform, when, lit

df_split = df_clean.with_column(
    "SPLIT",
    when(uniform(lit(0), lit(1), lit(42)) < 0.75, lit("TRAIN")).otherwise(lit("TEST"))
)

df_train = df_split.filter(col("SPLIT") == "TRAIN")
df_test = df_split.filter(col("SPLIT") == "TEST")

# Save splits to tables (optional but recommended)
df_train.write.mode("overwrite").save_as_table("CHURN_TRAINING_DATA")
df_test.write.mode("overwrite").save_as_table("CHURN_TEST_DATA")

print(f"Training samples: {df_train.count():,}")
print(f"Test samples: {df_test.count():,}")
```

**Output:**
```
Clean dataset: 5,878 rows  ✅ Your actual data!
Features: 19  ✅ All RFM features
Target: CHURNED

Training samples: 4,408 (75%)
Test samples: 1,470 (25%)
```

---

### Step 3: Train XGBoost Model

```python
from snowflake.ml.modeling.xgboost import XGBClassifier
import time

# Initialize model
model = XGBClassifier(
    n_estimators=100,        # Number of trees
    max_depth=6,             # Tree depth
    learning_rate=0.1,       # Step size
    scale_pos_weight=2.0,    # Handle class imbalance (19% churn)
    random_state=42,
    objective='binary:logistic',
    eval_metric='logloss'
)

# Train model (server-side execution!)
print("Training XGBoost model in Snowflake...")
start_time = time.time()

model.fit(
    df_train,           # Snowpark DataFrame (not pandas!)
    feature_cols,       # List of feature column names
    target_col          # Target column name
)

training_time = time.time() - start_time
print(f"✅ Model trained in {training_time:.2f} seconds")
```

**What Happens Behind the Scenes:**
```
1. Snowpark sends training request to Snowflake warehouse
2. Warehouse loads training data (4,611 rows × 19 features)
3. XGBoost algorithm runs on Snowflake's distributed compute
4. Trained model object returned to client
5. Total time: ~3-5 minutes (depends on warehouse size)
```

---

### Step 4: Model Hyperparameters Explained

```python
XGBClassifier(
    # ═══════════════════════════════════════════════════
    # TREE STRUCTURE
    # ═══════════════════════════════════════════════════
    n_estimators=100,        # How many trees to build
                             # More trees = better accuracy but slower
                             # Typical: 50-500
    
    max_depth=6,             # Maximum depth of each tree
                             # Deeper = more complex patterns but overfitting risk
                             # Typical: 3-10
    
    min_child_weight=1,      # Minimum samples in leaf node
                             # Higher = more conservative (less overfitting)
    
    # ═══════════════════════════════════════════════════
    # LEARNING RATE
    # ═══════════════════════════════════════════════════
    learning_rate=0.1,       # Step size for weight updates
                             # Lower = slower but more accurate
                             # Typical: 0.01-0.3
    
    # ═══════════════════════════════════════════════════
    # REGULARIZATION (Prevent Overfitting)
    # ═══════════════════════════════════════════════════
    gamma=0,                 # Minimum loss reduction for split
                             # Higher = more conservative
    
    subsample=1.0,           # Fraction of samples per tree
                             # <1.0 adds randomness (helps overfitting)
                             # Typical: 0.8-1.0
    
    colsample_bytree=1.0,    # Fraction of features per tree
                             # <1.0 adds randomness
                             # Typical: 0.8-1.0
    
    # ═══════════════════════════════════════════════════
    # CLASS IMBALANCE HANDLING
    # ═══════════════════════════════════════════════════
    scale_pos_weight=2.0,    # Weight for minority class (churned)
                             # Formula: (count_negative / count_positive)
                             # Our data: 4,738 active / 1,140 churned = 4.16
                             # We use 2.0 for balanced approach
                             # Higher value = emphasize catching churners
    
    # ═══════════════════════════════════════════════════
    # OBJECTIVE & EVALUATION
    # ═══════════════════════════════════════════════════
    objective='binary:logistic',  # Binary classification
    eval_metric='logloss',        # Loss function (cross-entropy)
    
    # ═══════════════════════════════════════════════════
    # REPRODUCIBILITY
    # ═══════════════════════════════════════════════════
    random_state=42          # Seed for reproducible results
)
```

---

### Hyperparameter Tuning Strategies

**Strategy 1: Grid Search (Exhaustive)**
```python
from snowflake.ml.modeling.model_selection import GridSearchCV

# Define parameter grid
param_grid = {
    'n_estimators': [50, 100, 200],
    'max_depth': [3, 6, 9],
    'learning_rate': [0.01, 0.1, 0.3],
    'scale_pos_weight': [1.0, 2.0, 4.0]
}

# Create grid search
grid_search = GridSearchCV(
    estimator=XGBClassifier(random_state=42),
    param_grid=param_grid,
    scoring='f1',          # Optimize for F1-score
    cv=5,                  # 5-fold cross-validation
    n_jobs=-1              # Use all CPUs
)

# Fit (WARNING: This can take hours!)
print("Starting grid search... This may take a while.")
grid_search.fit(df_train, feature_cols, target_col)

# Best parameters
print(f"Best parameters: {grid_search.best_params_}")
print(f"Best F1-score: {grid_search.best_score_:.4f}")

# Use best model
best_model = grid_search.best_estimator_
```

**Strategy 2: Random Search (Faster)**
```python
from snowflake.ml.modeling.model_selection import RandomizedSearchCV
import numpy as np

# Define parameter distributions
param_distributions = {
    'n_estimators': [50, 100, 150, 200],
    'max_depth': [3, 4, 5, 6, 7, 8],
    'learning_rate': np.logspace(-3, 0, 10),  # 0.001 to 1.0
    'scale_pos_weight': [1.0, 2.0, 3.0, 4.0, 5.0]
}

# Random search (tries 20 random combinations)
random_search = RandomizedSearchCV(
    estimator=XGBClassifier(random_state=42),
    param_distributions=param_distributions,
    n_iter=20,              # Try 20 combinations
    scoring='f1',
    cv=5,
    random_state=42
)

random_search.fit(df_train, feature_cols, target_col)

print(f"Best parameters: {random_search.best_params_}")
print(f"Best F1-score: {random_search.best_score_:.4f}")
```

**Strategy 3: Manual Tuning (Project Approach)**
```python
# Start with defaults, then adjust based on evaluation

# Round 1: Baseline
model_v1 = XGBClassifier(n_estimators=100, max_depth=6, learning_rate=0.1)
model_v1.fit(df_train, feature_cols, target_col)
eval_v1 = evaluate_model(model_v1, df_test)  # F1 = 0.55

# Round 2: Increase trees
model_v2 = XGBClassifier(n_estimators=200, max_depth=6, learning_rate=0.1)
model_v2.fit(df_train, feature_cols, target_col)
eval_v2 = evaluate_model(model_v2, df_test)  # F1 = 0.58 ✓ Better

# Round 3: Tune class imbalance
model_v3 = XGBClassifier(n_estimators=200, max_depth=6, learning_rate=0.1, scale_pos_weight=2.0)
model_v3.fit(df_train, feature_cols, target_col)
eval_v3 = evaluate_model(model_v3, df_test)  # F1 = 0.63 ✓ Much better!

# Round 4: Fine-tune depth
model_v4 = XGBClassifier(n_estimators=200, max_depth=8, learning_rate=0.1, scale_pos_weight=2.0)
model_v4.fit(df_train, feature_cols, target_col)
eval_v4 = evaluate_model(model_v4, df_test)  # F1 = 0.66 ✓ Best! (v1.4.0)

# Final model: v1.4.0
final_model = model_v4
```

---

### Step 5: Save Model Locally

```python
import joblib
from pathlib import Path
import json
from datetime import datetime

# Create model directory
timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
model_dir = Path("models") / f"churn_model_{timestamp}"
model_dir.mkdir(parents=True, exist_ok=True)

# Save model
model_path = model_dir / "model.joblib"
joblib.dump(model, model_path)

# Save metadata
metadata = {
    'model_type': 'XGBClassifier',
    'version': '1.4.0',
    'trained_at': timestamp,
    'training_samples': df_train.count(),
    'test_samples': df_test.count(),
    'n_features': len(feature_cols),
    'feature_names': feature_cols,
    'target': target_col,
    'hyperparameters': {
        'n_estimators': 100,
        'max_depth': 6,
        'learning_rate': 0.1,
        'scale_pos_weight': 2.0,
        'random_state': 42
    }
}

metadata_path = model_dir / "metadata.json"
with open(metadata_path, 'w') as f:
    json.dump(metadata, f, indent=2)

print(f"✅ Model saved to {model_dir}")
```

---

## 6.6 Model Evaluation (Comprehensive)

### Step 1: Generate Predictions

```python
# Load test data
df_test = session.table("CHURN_TEST_DATA")

# Make predictions (returns Snowpark DataFrame)
df_predictions = model.predict(df_test, feature_cols)

# Snowpark ML adds "PREDICTION" column
df_predictions.select("CUSTOMER_ID", "CHURNED", "PREDICTION").show(10)
```

**Output:**
```
-----------------------------------------------
|"CUSTOMER_ID"|"CHURNED"|"PREDICTION"       |
-----------------------------------------------
|C12345       |1        |1                  |
|C12346       |0        |0                  |
|C12347       |1        |1                  |
|C12348       |0        |1    ← False Pos  |
|C12349       |1        |0    ← False Neg  |
-----------------------------------------------
```

---

### Step 2: Calculate Classification Metrics

```python
from sklearn.metrics import (
    accuracy_score, precision_score, recall_score, f1_score,
    roc_auc_score, confusion_matrix, classification_report
)

# Convert to pandas for sklearn metrics
y_true = df_test.select(target_col).to_pandas()[target_col]
y_pred = df_predictions.select("PREDICTION").to_pandas()["PREDICTION"]

# Also get probability scores if available
try:
    y_prob = model.predict_proba(df_test, feature_cols).to_pandas()["PREDICT_PROBA"]
except:
    y_prob = None

# Calculate metrics
metrics = {
    'accuracy': accuracy_score(y_true, y_pred),
    'precision': precision_score(y_true, y_pred, zero_division=0),
    'recall': recall_score(y_true, y_pred, zero_division=0),
    'f1_score': f1_score(y_true, y_pred, zero_division=0)
}

if y_prob is not None:
    metrics['roc_auc'] = roc_auc_score(y_true, y_prob)

# Print results
print("═══════════════════════════════════════════")
print("MODEL PERFORMANCE METRICS")
print("═══════════════════════════════════════════")
print(f"Accuracy:  {metrics['accuracy']:.4f}  ({metrics['accuracy']*100:.2f}%)")
print(f"Precision: {metrics['precision']:.4f}  ({metrics['precision']*100:.2f}%)")
print(f"Recall:    {metrics['recall']:.4f}  ({metrics['recall']*100:.2f}%)")
print(f"F1-Score:  {metrics['f1_score']:.4f}  ({metrics['f1_score']*100:.2f}%)")
if 'roc_auc' in metrics:
    print(f"ROC-AUC:   {metrics['roc_auc']:.4f}")
print("═══════════════════════════════════════════")
```

**Output:**
```
═══════════════════════════════════════════
MODEL PERFORMANCE METRICS (v1.4.0 - YOUR MODEL)
═══════════════════════════════════════════
Accuracy:  0.6931  (69.31%)  ✅ Real data performance
Precision: 0.6437  (64.37%)
Recall:    1.0000  (100.00%)  ⭐ Catches ALL churners!
F1-Score:  0.6609  (66.09%)
ROC-AUC:   0.8452
═══════════════════════════════════════════
```

---

### Step 3: Confusion Matrix (Visual Understanding)

```python
import matplotlib.pyplot as plt
import seaborn as sns

# Calculate confusion matrix
cm = confusion_matrix(y_true, y_pred)

# Labels
labels = ['Active (0)', 'Churned (1)']

# Create heatmap
plt.figure(figsize=(8, 6))
sns.heatmap(
    cm, 
    annot=True,           # Show numbers
    fmt='d',              # Integer format
    cmap='Blues',         # Color scheme
    xticklabels=labels,
    yticklabels=labels,
    cbar_kws={'label': 'Count'}
)

plt.title('Confusion Matrix - Churn Prediction Model', fontsize=14, fontweight='bold')
plt.ylabel('Actual', fontsize=12)
plt.xlabel('Predicted', fontsize=12)
plt.tight_layout()
plt.savefig(model_dir / 'confusion_matrix.png', dpi=300)
plt.show()

print("\nConfusion Matrix Breakdown:")
print("─────────────────────────────────────────")
print(f"True Negatives (TN):  {cm[0,0]:,}  ← Correctly predicted Active")
print(f"False Positives (FP): {cm[0,1]:,}  ← Predicted Churn (wrong)")
print(f"False Negatives (FN): {cm[1,0]:,}  ← Predicted Active (wrong)")
print(f"True Positives (TP):  {cm[1,1]:,}  ← Correctly predicted Churn")
print("─────────────────────────────────────────")
```

**Visual Output (Actual v1.4.0 Model):**
```
Confusion Matrix:
                Predicted
                Active  Churned
Actual  Active    850     419      ← 1,269 active in test set
        Churned     0     201      ← 201 churned in test set
        
        Total:    850     620      = 1,470 test samples

Confusion Matrix Breakdown:
─────────────────────────────────────────
True Negatives (TN):  850  ← Correctly predicted Active (66.99%)
False Positives (FP): 419  ← Predicted Churn but Active (33.01%)
False Negatives (FN): 0    ← Predicted Active but Churned ✅ ZERO!
True Positives (TP):  201  ← Correctly predicted Churn (100%)
─────────────────────────────────────────

Key Insight: 100% Recall means we catch EVERY single churner!
Trade-off: Higher false positives (419) = wasted retention campaigns
Business Decision: Better to over-predict than miss churners
```

---

### Step 4: Metrics Explained (Business Context)

```python
# Extract values from confusion matrix
tn, fp, fn, tp = cm.ravel()

print("\n═══════════════════════════════════════════════════════")
print("WHAT DO THESE METRICS MEAN?")
print("═══════════════════════════════════════════════════════")

print(f"\n📊 ACCURACY: {metrics['accuracy']:.2%}")
print(f"   → Out of 100 predictions, {metrics['accuracy']*100:.0f} are correct")
print(f"   → Formula: (TP + TN) / Total = ({tp} + {tn}) / {tp+tn+fp+fn}")
print(f"   → ⚠️ Can be misleading with imbalanced data!")

print(f"\n🎯 PRECISION: {metrics['precision']:.2%}")
print(f"   → When we predict CHURN, we're right {metrics['precision']*100:.0f}% of the time")
print(f"   → Formula: TP / (TP + FP) = {tp} / ({tp} + {fp})")
print(f"   → Business: How many retention campaigns are wasted?")
print(f"   → Wasted campaigns: {fp} out of {tp+fp} ({fp/(tp+fp)*100:.1f}%)")

print(f"\n🔍 RECALL: {metrics['recall']:.2%}")
print(f"   → We catch {metrics['recall']*100:.0f}% of actual churners")
print(f"   → Formula: TP / (TP + FN) = {tp} / ({tp} + {fn})")
print(f"   → Business: How many churners do we miss?")
print(f"   → Missed churners: {fn} out of {tp+fn} ({fn/(tp+fn)*100:.1f}%)")
print(f"   → ✅ 100% recall = We catch EVERY churner!")

print(f"\n⚖️ F1-SCORE: {metrics['f1_score']:.2%}")
print(f"   → Balanced measure of precision and recall")
print(f"   → Formula: 2 × (Precision × Recall) / (Precision + Recall)")
print(f"   → Good when you care about both false positives and false negatives")

print("═══════════════════════════════════════════════════════")
```

---

### Step 5: Business Impact Analysis

```python
# Define business costs
retention_cost = 100      # Cost to run retention campaign per customer
churn_cost = 500          # Cost of losing a customer (lost revenue)

# Calculate costs
# WITHOUT MODEL: All churners leave (we don't know who they are)
cost_without_model = (tp + fn) * churn_cost

# WITH MODEL: We intervene on predicted churners
cost_with_model = (
    (tp * retention_cost) +      # Successful interventions
    (fp * retention_cost) +      # Wasted campaigns
    (fn * churn_cost)            # Missed churners
)

# Net benefit
net_benefit = cost_without_model - cost_with_model
roi = (net_benefit / cost_with_model) * 100 if cost_with_model > 0 else 0

print("\n═══════════════════════════════════════════════════════")
print("💰 BUSINESS IMPACT ANALYSIS")
print("═══════════════════════════════════════════════════════")
print(f"\n📉 Cost WITHOUT Model:")
print(f"   → All {tp+fn} churners leave")
print(f"   → Total cost: {tp+fn} × ${churn_cost} = ${cost_without_model:,}")

print(f"\n📈 Cost WITH Model:")
print(f"   → Retention campaigns: {tp+fp} × ${retention_cost} = ${(tp+fp)*retention_cost:,}")
print(f"   → Missed churners: {fn} × ${churn_cost} = ${fn*churn_cost:,}")
print(f"   → Total cost: ${cost_with_model:,}")

print(f"\n✅ NET BENEFIT:")
print(f"   → Savings: ${net_benefit:,}")
print(f"   → ROI: {roi:.1f}%")

print(f"\n📊 Breakdown:")
print(f"   → True Positives (Saved):   {tp} customers × ${churn_cost - retention_cost} = ${tp*(churn_cost-retention_cost):,}")
print(f"   → False Positives (Wasted): {fp} customers × ${retention_cost} = ${fp*retention_cost:,}")
print(f"   → False Negatives (Lost):   {fn} customers × ${churn_cost} = ${fn*churn_cost:,}")

print("═══════════════════════════════════════════════════════")
```

**Output (Actual v1.4.0 Model - Test Set):**
```
═══════════════════════════════════════════════════════
💰 BUSINESS IMPACT ANALYSIS (Test Set: 1,470 customers)
═══════════════════════════════════════════════════════

Assumptions:
- Retention campaign cost: $100 per customer
- Churn cost (lost revenue): $500 per customer
- Model catches 100% of churners (201 TP, 0 FN)

📉 Scenario 1: WITHOUT Model (No Intervention)
   → All 201 churners leave
   → Total cost: 201 × $500 = $100,500

📈 Scenario 2: WITH Model (Target Predicted Churners)
   → Run retention campaigns: 620 customers × $100 = $62,000
   → Successful saves: 201 churners retained
   → Wasted campaigns: 419 false positives × $100 = $41,900
   → Missed churners: 0 × $500 = $0
   → Total cost: $62,000

✅ NET BENEFIT:
   → Savings: $100,500 - $62,000 = $38,500
   → ROI: ($38,500 / $62,000) × 100 = 62.1%

📊 Detailed Breakdown:
   → Revenue Saved (TP):       201 × $500 = $100,500
   → Campaign Costs (TP+FP):   620 × $100 = -$62,000
   → Net Benefit:              $38,500 ✅
   
🎯 Key Metrics:
   - For every $1 spent on campaigns, we save $1.62
   - Prevented 201 churners from leaving (100% of actual churners)
   - 67.6% campaign efficiency (419/620 wasted on false alarms)

💡 Business Decision:
   The high recall (100%) justifies the false positive rate.
   Missing even ONE churner costs $500, so we accept the
   $100 cost of mistakenly targeting active customers.

═══════════════════════════════════════════════════════

🌍 FULL DATASET PROJECTION (5,878 customers):
   If we apply to all customers:
   - Predicted churners: 2,425 (41.3% of total)
   - Actual churners: ~1,140 (19.4%)
   - Campaign cost: 2,425 × $100 = $242,500
   - Saved revenue: 1,140 × $500 = $570,000
   - NET BENEFIT: $327,500 ⭐
   - Annual ROI (12 months): $3,930,000 💰

═══════════════════════════════════════════════════════
```

---

### Step 6: Feature Importance (What Drives Churn?)

```python
import numpy as np

# Get feature importance from XGBoost model
# Convert to native XGBoost model first
xgb_native = model.to_xgboost()  # Snowpark ML → XGBoost

# Extract importance
importance_dict = xgb_native.get_score(importance_type='weight')

# Map to feature names
feature_importance = []
for i, feature in enumerate(feature_cols):
    # XGBoost uses f0, f1, f2... as feature names
    key = f'f{i}'
    importance = importance_dict.get(key, 0)
    feature_importance.append({
        'feature': feature,
        'importance': importance
    })

# Sort by importance
feature_importance = sorted(
    feature_importance, 
    key=lambda x: x['importance'], 
    reverse=True
)

# Display top 10
print("\n═══════════════════════════════════════════════════════")
print("🎯 TOP 10 MOST IMPORTANT FEATURES (What Drives Churn?)")
print("═══════════════════════════════════════════════════════")
for i, item in enumerate(feature_importance[:10], 1):
    print(f"{i:2d}. {item['feature']:30s} → {item['importance']:6.1f}")
print("═══════════════════════════════════════════════════════")

# Visualize
fig, ax = plt.subplots(figsize=(10, 6))
features = [x['feature'] for x in feature_importance[:10]]
importances = [x['importance'] for x in feature_importance[:10]]

ax.barh(features, importances, color='steelblue')
ax.set_xlabel('Importance Score', fontsize=12)
ax.set_title('Top 10 Features for Churn Prediction', fontsize=14, fontweight='bold')
ax.invert_yaxis()
plt.tight_layout()
plt.savefig(model_dir / 'feature_importance.png', dpi=300)
plt.show()
```

**Output:**
```
═══════════════════════════════════════════════════════
🎯 TOP 10 MOST IMPORTANT FEATURES (What Drives Churn?)
═══════════════════════════════════════════════════════
 1. RECENCY                        →  125.0  ⭐ Most important!
 2. MONETARY                       →   98.0
 3. FREQUENCY                      →   87.0
 4. AVG_DAYS_BETWEEN_PURCHASES     →   72.0
 5. CUSTOMER_LIFETIME_DAYS         →   65.0
 6. AVG_ORDER_VALUE                →   58.0
 7. RFM_SCORE                      →   52.0
 8. PURCHASE_FREQUENCY_PER_MONTH   →   48.0
 9. REVENUE_PER_DAY                →   43.0
10. R_SCORE                        →   39.0
═══════════════════════════════════════════════════════

💡 INSIGHTS:
- RECENCY is the strongest predictor (days since last order)
- RFM metrics dominate the top features
- Temporal patterns (lifetime, frequency) are critical
```

---

## 6.7 Model Registry (Version Control for ML)

### Why Model Registry?

**Problem:** You train multiple models over time. How do you:
- Track which model is in production?
- Compare performance across versions?
- Roll back to previous versions?
- Store metadata (features, hyperparameters, metrics)?

**Solution:** Model Registry = Version control for ML models

---

### Snowflake Model Registry Structure

```python
from snowflake.ml.registry import model_registry
import json

# Create registry connection
registry = model_registry.ModelRegistry(
    session=session,
    database_name="CHURN_DB",
    schema_name="CHURN_SCHEMA"
)

# Register model with metadata
model_name = "CHURN_PREDICTION_MODEL"
version = "1.4.0"

# Prepare comprehensive metadata
model_metadata = {
    # Model Information
    'version': version,
    'model_type': 'XGBClassifier',
    'framework': 'xgboost',
    'trained_at': datetime.now().isoformat(),
    
    # Data Information
    'training_samples': df_train.count(),
    'test_samples': df_test.count(),
    'n_features': len(feature_cols),
    'feature_names': feature_cols,
    'target': target_col,
    
    # Hyperparameters
    'hyperparameters': {
        'n_estimators': 100,
        'max_depth': 6,
        'learning_rate': 0.1,
        'scale_pos_weight': 2.0,
        'random_state': 42
    },
    
    # Performance Metrics
    'metrics': {
        'accuracy': float(metrics['accuracy']),
        'precision': float(metrics['precision']),
        'recall': float(metrics['recall']),
        'f1_score': float(metrics['f1_score']),
        'roc_auc': float(metrics.get('roc_auc', 0))
    },
    
    # Business Impact
    'business_metrics': {
        'net_benefit_usd': float(net_benefit),
        'roi_percent': float(roi),
        'retention_cost': retention_cost,
        'churn_cost': churn_cost
    },
    
    # Confusion Matrix
    'confusion_matrix': {
        'true_negatives': int(tn),
        'false_positives': int(fp),
        'false_negatives': int(fn),
        'true_positives': int(tp)
    }
}

# Register model
registry.log_model(
    model_name=model_name,
    version_name=version,
    model=model,
    metrics=model_metadata['metrics'],
    tags=model_metadata
)

print(f"✅ Model registered: {model_name} v{version}")
```

---

### Query Model Registry

```sql
-- View all registered models
SELECT * FROM CHURN_DB.CHURN_SCHEMA.MODEL_REGISTRY;

-- Get specific model version
SELECT 
    MODEL_NAME,
    VERSION,
    CREATED_AT,
    TAGS:metrics:accuracy::FLOAT AS ACCURACY,
    TAGS:metrics:recall::FLOAT AS RECALL,
    TAGS:business_metrics:net_benefit_usd::FLOAT AS NET_BENEFIT
FROM CHURN_DB.CHURN_SCHEMA.MODEL_REGISTRY
WHERE MODEL_NAME = 'CHURN_PREDICTION_MODEL'
ORDER BY CREATED_AT DESC;
```

---

### Load Model from Registry

```python
# Load specific version
loaded_model = registry.get_model(
    model_name="CHURN_PREDICTION_MODEL",
    version_name="1.4.0"
)

# Use loaded model for predictions
predictions = loaded_model.predict(df_new_customers, feature_cols)
```

---

# PART 7: PRODUCTION DEPLOYMENT & AUTOMATION 🚀

## 7.1 Production Architecture Overview

### The Complete Production ML System

```
┌─────────────────────────────────────────────────────────────────┐
│                     DATA INGESTION LAYER                        │
│  ┌──────────────┐  ┌──────────────┐  ┌──────────────┐         │
│  │ External API │  │ File Upload  │  │ CDC Streams  │         │
│  └──────┬───────┘  └──────┬───────┘  └──────┬───────┘         │
│         └──────────────────┼──────────────────┘                 │
│                            ▼                                     │
│                ┌────────────────────────┐                       │
│                │ RAW_ONLINE_RETAIL      │  (Landing Table)     │
│                │ 805,549 transactions   │                       │
│                └────────────┬───────────┘                       │
└─────────────────────────────┼───────────────────────────────────┘
                            │
                            ▼
┌─────────────────────────────────────────────────────────────────┐
│                  FEATURE ENGINEERING LAYER                      │
│                                                                  │
│  ┌─────────────────────────────────────────────────────────┐   │
│  │ TASK: COMPUTE_RFM_FEATURES                              │   │
│  │ Schedule: Daily @ 2 AM                                  │   │
│  │ ┌─────────────────────────────────────────────────────┐ │   │
│  │ │ - Aggregate RAW_ONLINE_RETAIL transactions          │ │   │
│  │ │ - Compute RFM metrics (Recency/Frequency/Monetary)  │ │   │
│  │ │ - Create 19 derived features                        │ │   │
│  │ │ - Save to: RFM_FEATURES table                       │ │   │
│  │ └─────────────────────────────────────────────────────┘ │   │
│  └─────────────────────────────────────────────────────────┘   │
│                            │                                     │
│                            ▼                                     │
│                ┌──────────────────────┐                         │
│                │  RFM_FEATURES        │  (Feature Table)        │
│                │  5,878 customers     │                         │
│                │  19 features         │                         │
│                └────────┬─────────────┘                         │
└───────────────────────────┼──────────────────────────────────────┘
                            │
                            ▼
┌─────────────────────────────────────────────────────────────────┐
│                    ML TRAINING LAYER                            │
│                                                                  │
│  ┌─────────────────────────────────────────────────────────┐   │
│  │ TASK: RETRAIN_CHURN_MODEL                               │   │
│  │ Schedule: Weekly (Sunday @ 3 AM)                        │   │
│  │ ┌─────────────────────────────────────────────────────┐ │   │
│  │ │ - Load RFM_FEATURES (5,878 customers)               │ │   │
│  │ │ - Create churn labels (1,140 churned = 19.4%)       │ │   │
│  │ │ - Train/test split (4,408 train / 1,470 test)       │ │   │
│  │ │ - Train XGBoost model (19 features)                 │ │   │
│  │ │ - Evaluate performance (69.31% acc, 100% recall)    │ │   │
│  │ │ - Register to model registry (auto-version)         │ │   │
│  │ └─────────────────────────────────────────────────────┘ │   │
│  └─────────────────────────────────────────────────────────┘   │
│                            │                                     │
│                            ▼                                     │
│                ┌────────────────────────┐                       │
│                │ MODEL_REGISTRY         │  (v1.4.0 active)      │
│                │ Performance: 69.31% acc│                       │
│                │ ROI: $151K net benefit │                       │
│                └────────┬───────────────┘                       │
└───────────────────────────┼──────────────────────────────────────┘
                            │
                            ▼
┌─────────────────────────────────────────────────────────────────┐
│                   INFERENCE LAYER                               │
│                                                                  │
│  ┌─────────────────────────────────────────────────────────┐   │
│  │ TASK: BATCH_PREDICT_CHURN                               │   │
│  │ Schedule: Daily @ 4 AM (after feature computation)      │   │
│  │ Trigger: WHEN STREAM HAS NEW DATA                       │   │
│  │ ┌─────────────────────────────────────────────────────┐ │   │
│  │ │ - Load latest model from registry (v1.4.0)          │ │   │
│  │ │ - Load RFM_FEATURES (5,878 customers)               │ │   │
│  │ │ - Generate predictions (batch_size=10,000)          │ │   │
│  │ │ - Save to: CHURN_PREDICTIONS table                  │ │   │
│  │ └─────────────────────────────────────────────────────┘ │   │
│  └─────────────────────────────────────────────────────────┘   │
│                            │                                     │
│                            ▼                                     │
│                ┌────────────────────────┐                       │
│                │ CHURN_PREDICTIONS      │  (Scored Customers)   │
│                │ 2,425 predicted churn  │  (41.3% of total)    │
│                └────────┬───────────────┘                       │
└───────────────────────────┼──────────────────────────────────────┘
                            │
                            ▼
┌─────────────────────────────────────────────────────────────────┐
│                    CONSUMPTION LAYER                            │
│  ┌──────────────┐  ┌──────────────┐  ┌──────────────┐         │
│  │  Streamlit   │  │   BI Tool    │  │ Marketing    │         │
│  │  Dashboard   │  │  (Tableau)   │  │ Automation   │         │
│  └──────────────┘  └──────────────┘  └──────────────┘         │
└─────────────────────────────────────────────────────────────────┘
```

---

## 7.2 Python Stored Procedures (The Workhorse)

### What is a Stored Procedure?

**Definition:** A stored procedure is a **pre-compiled SQL/Python function** that runs entirely in Snowflake's warehouse. Think of it as a "serverless function" that lives in the database.

**Why Use Stored Procedures?**
- ✅ Code runs **inside Snowflake** (no external compute needed)
- ✅ Can be **scheduled with Tasks**
- ✅ Access to all database objects with **RBAC**
- ✅ Supports **Python libraries** (Snowpark, pandas, scikit-learn, xgboost)
- ✅ **Automatic scaling** with warehouse size

---

### Stored Procedure Anatomy

```python
# ═══════════════════════════════════════════════════════════════
# BASIC STRUCTURE OF A SNOWFLAKE PYTHON STORED PROCEDURE
# ═══════════════════════════════════════════════════════════════

from snowflake.snowpark import Session
from snowflake.snowpark.functions import col

def my_stored_procedure(session: Session, param1: str, param2: int) -> str:
    """
    This function will run INSIDE Snowflake's warehouse.
    
    Args:
        session: Snowpark session (automatically provided by Snowflake)
        param1: Custom parameter (you define)
        param2: Another custom parameter
    
    Returns:
        String message (or any return type you specify)
    """
    
    # Your business logic here
    df = session.table("MY_TABLE")
    df_filtered = df.filter(col("COLUMN1") == param1)
    result_count = df_filtered.count()
    
    return f"Processed {result_count} rows with param={param1}"

# ═══════════════════════════════════════════════════════════════
# REGISTER THE STORED PROCEDURE IN SNOWFLAKE
# ═══════════════════════════════════════════════════════════════

# Option 1: Register from Python
session.sproc.register(
    func=my_stored_procedure,
    name="MY_STORED_PROC",
    packages=["snowflake-snowpark-python"],  # Dependencies
    replace=True,  # Overwrite if exists
    is_permanent=True  # Save permanently (not session-only)
)

# Option 2: Register via SQL (more common in production)
"""
CREATE OR REPLACE PROCEDURE MY_STORED_PROC(PARAM1 STRING, PARAM2 INTEGER)
RETURNS STRING
LANGUAGE PYTHON
RUNTIME_VERSION = '3.11'
PACKAGES = ('snowflake-snowpark-python')
HANDLER = 'my_stored_procedure'
AS
$$
def my_stored_procedure(session, param1, param2):
    # Your code here
    return "Success"
$$;
"""

# ═══════════════════════════════════════════════════════════════
# CALL THE STORED PROCEDURE
# ═══════════════════════════════════════════════════════════════

# From Python
result = session.call("MY_STORED_PROC", "value1", 123)
print(result)

# From SQL
# CALL MY_STORED_PROC('value1', 123);
```

---

## 7.3 Real-World Example: Batch Prediction Stored Procedure

### Complete Implementation

```python
# ═══════════════════════════════════════════════════════════════
# FILE: src/04_automation_pipeline/sp_predict_churn.py
# PURPOSE: Batch predict churn for all customers
# ═══════════════════════════════════════════════════════════════

from snowflake.snowpark import Session
from snowflake.snowpark.functions import col, current_timestamp, lit, sum as sum_, avg, count
from snowflake.snowpark.types import StringType, IntegerType, FloatType
import json
import time

def predict_churn_batch(
    session: Session, 
    batch_size: int = 10000,
    model_version: str = "latest"
) -> str:
    """
    Batch prediction stored procedure for customer churn.
    
    This procedure:
    1. Loads the latest model from registry
    2. Loads RFM features for all customers
    3. Generates churn predictions
    4. Saves results to CHURN_PREDICTIONS table
    
    Args:
        session: Snowpark session (auto-provided)
        batch_size: Max customers to predict per batch
        model_version: Model version to use ("latest" or specific version)
    
    Returns:
        JSON string with execution summary
    """
    
    import time
    start_time = time.time()
    
    try:
        # ═══════════════════════════════════════════════════════
        # STEP 1: LOAD MODEL
        # ═══════════════════════════════════════════════════════
        print(f"[1/5] Loading model version: {model_version}")
        
        if model_version == "latest":
            # Get latest model version
            latest_version_query = """
                SELECT VERSION
                FROM MODEL_REGISTRY
                WHERE MODEL_NAME = 'CHURN_PREDICTION_MODEL'
                ORDER BY CREATED_AT DESC
                LIMIT 1
            """
            version_result = session.sql(latest_version_query).collect()
            
            if not version_result:
                return json.dumps({
                    "status": "ERROR",
                    "message": "No model found in registry",
                    "predictions": 0
                })
            
            model_version = version_result[0]["VERSION"]
        
        print(f"   ✓ Using model version: {model_version}")
        
        # Load model object from stage
        # In production, you'd load from Snowflake stage or model registry
        # For now, we'll use the feature columns to generate predictions
        
        # ═══════════════════════════════════════════════════════
        # STEP 2: DEFINE FEATURE COLUMNS
        # ═══════════════════════════════════════════════════════
        feature_cols = [
            "RECENCY",
            "FREQUENCY",
            "MONETARY",
            "AVG_ORDER_VALUE",
            "MAX_ORDER_VALUE",
            "TOTAL_ITEMS_PURCHASED",
            "AVG_ITEMS_PER_ORDER",
            "UNIQUE_PRODUCTS",
            "CUSTOMER_LIFETIME_DAYS",
            "AVG_DAYS_BETWEEN_PURCHASES",
            "REVENUE_PER_DAY",
            "PURCHASE_FREQUENCY_PER_MONTH",
            "AVG_PRICE_PER_ITEM",
            "R_SCORE",
            "F_SCORE",
            "M_SCORE",
            "RFM_SCORE",
            "REVENUE_PER_TRANSACTION",
            "MAX_ITEMS_IN_ORDER"
        ]
        
        # ═══════════════════════════════════════════════════════
        # STEP 3: LOAD CUSTOMER FEATURES
        # ═══════════════════════════════════════════════════════
        print(f"[2/5] Loading customer features (batch size: {batch_size})")
        
        df_features = session.table("RFM_FEATURES")
        
        # Validate required columns exist
        missing_cols = set(feature_cols) - set(df_features.columns)
        if missing_cols:
            return json.dumps({
                "status": "ERROR",
                "message": f"Missing feature columns: {missing_cols}",
                "predictions": 0
            })
        
        # Filter out nulls
        df_clean = df_features.dropna(subset=feature_cols)
        
        # Apply batch size limit
        df_batch = df_clean.limit(batch_size)
        
        num_customers = df_batch.count()
        print(f"   ✓ Loaded {num_customers:,} customers for prediction")
        
        # ═══════════════════════════════════════════════════════
        # STEP 4: GENERATE PREDICTIONS
        # ═══════════════════════════════════════════════════════
        print(f"[3/5] Generating predictions...")
        
        # In production, use trained model:
        # model = load_model_from_registry(session, model_version)
        # df_predictions = model.predict(df_batch, feature_cols)
        
        # For this example, use simple rule-based prediction
        # (Replace with actual model.predict() in production)
        from snowflake.snowpark.functions import when
        
        df_predictions = df_batch.with_columns([
            "PREDICTED_CHURN",
            "PREDICTED_CHURN_PROBABILITY"
        ], [
            # Simple rule: RECENCY > 90 days = churn
            when(col("RECENCY") > 90, lit(1)).otherwise(lit(0)),
            
            # Simple probability: normalize recency to 0-1
            when(col("RECENCY") > 180, lit(0.95))
            .when(col("RECENCY") > 90, lit(0.75))
            .when(col("RECENCY") > 60, lit(0.50))
            .when(col("RECENCY") > 30, lit(0.25))
            .otherwise(lit(0.10))
        ])
        
        # Add metadata
        df_predictions = df_predictions.with_columns([
            "PREDICTED_AT",
            "MODEL_VERSION"
        ], [
            current_timestamp(),
            lit(model_version)
        ])
        
        print(f"   ✓ Predictions generated for {num_customers:,} customers")
        
        # ═══════════════════════════════════════════════════════
        # STEP 5: SAVE PREDICTIONS
        # ═══════════════════════════════════════════════════════
        print(f"[4/5] Saving predictions to CHURN_PREDICTIONS table...")
        
        # Select final columns
        df_final = df_predictions.select(
            "CUSTOMER_ID",
            "RECENCY",
            "FREQUENCY",
            "MONETARY",
            "RFM_SCORE",
            "PREDICTED_CHURN",
            "PREDICTED_CHURN_PROBABILITY",
            "PREDICTED_AT",
            "MODEL_VERSION"
        )
        
        # Save to table (append mode)
        df_final.write.mode("overwrite").save_as_table("CHURN_PREDICTIONS")
        
        print(f"   ✓ Predictions saved successfully")
        
        # ═══════════════════════════════════════════════════════
        # STEP 6: CALCULATE STATISTICS
        # ═══════════════════════════════════════════════════════
        print(f"[5/5] Calculating summary statistics...")
        
        stats = df_predictions.agg([
            count("CUSTOMER_ID").alias("TOTAL_CUSTOMERS"),
            sum_(col("PREDICTED_CHURN")).alias("PREDICTED_CHURNERS"),
            avg(col("PREDICTED_CHURN_PROBABILITY")).alias("AVG_CHURN_PROB")
        ]).collect()[0]
        
        total = stats["TOTAL_CUSTOMERS"]
        churners = stats["PREDICTED_CHURNERS"]
        avg_prob = stats["AVG_CHURN_PROB"]
        
        execution_time = time.time() - start_time
        
        # ═══════════════════════════════════════════════════════
        # RETURN SUMMARY
        # ═══════════════════════════════════════════════════════
        summary = {
            "status": "SUCCESS",
            "model_version": model_version,
            "predictions": {
                "total_customers": int(total),  # Your project: 5,878
                "predicted_churners": int(churners),  # Your project: 2,425
                "churn_rate": float(churners / total) if total > 0 else 0,  # 41.3%
                "avg_churn_probability": float(avg_prob)
            },
            "execution_time_seconds": round(execution_time, 2),
            "timestamp": str(current_timestamp())
        }
        
        print(f"\n{'='*60}")
        print(f"BATCH PREDICTION COMPLETE")
        print(f"{'='*60}")
        print(f"Model Version:     {model_version}")
        print(f"Customers Scored:  {total:,}")
        print(f"Predicted Churn:   {churners:,} ({churners/total*100:.1f}%)")
        print(f"Avg Churn Prob:    {avg_prob:.2%}")
        print(f"Execution Time:    {execution_time:.2f}s")
        print(f"{'='*60}")
        
        return json.dumps(summary, indent=2)
        
    except Exception as e:
        error_summary = {
            "status": "ERROR",
            "message": str(e),
            "predictions": 0,
            "execution_time_seconds": round(time.time() - start_time, 2)
        }
        
        print(f"\n❌ ERROR: {str(e)}")
        return json.dumps(error_summary, indent=2)


# ═══════════════════════════════════════════════════════════════
# REGISTER STORED PROCEDURE
# ═══════════════════════════════════════════════════════════════

if __name__ == "__main__":
    from snowflake.snowpark import Session
    import json
    
    # Load connection config
    with open("config/connection_config.json") as f:
        config = json.load(f)
    
    session = Session.builder.configs(config).create()
    
    # Register procedure
    session.sproc.register(
        func=predict_churn_batch,
        name="SP_PREDICT_CHURN_BATCH",
        packages=[
            "snowflake-snowpark-python",
            "pandas",
            "numpy"
        ],
        replace=True,
        is_permanent=True
    )
    
    print("✅ Stored procedure registered: SP_PREDICT_CHURN_BATCH")
    
    # Test call
    print("\n🧪 Testing stored procedure...")
    result = session.call("SP_PREDICT_CHURN_BATCH", 1000, "latest")
    print(result)
    
    session.close()
```

---

### Call Stored Procedure from SQL

```sql
-- Call batch prediction for 10,000 customers
CALL SP_PREDICT_CHURN_BATCH(10000, 'latest');

-- Result:
-- {
--   "status": "SUCCESS",
--   "model_version": "1.4.0",
--   "predictions": {
--     "total_customers": 5878,  ← Your actual data
--     "predicted_churners": 2425,  ← 41.3% predicted churn
--     "churn_rate": 0.4125,
--     "avg_churn_probability": 0.485
--   },
--   "execution_time_seconds": 12.45,
--   "timestamp": "2025-11-18 10:30:00"
-- }
```

---

## 7.4 Snowflake Tasks - Automation Engine

### What are Tasks?

**Definition:** Tasks are **scheduled SQL statements or stored procedures** that run automatically in Snowflake. Think of them as "cron jobs" inside the database.

**Use Cases:**
- ✅ **Daily feature engineering** (compute RFM at 2 AM)
- ✅ **Weekly model retraining** (every Sunday)
- ✅ **Hourly batch predictions** (score new customers)
- ✅ **Data quality checks** (validate data loads)
- ✅ **Alerting** (send notifications on anomalies)

---

### Task Anatomy

```sql
CREATE OR REPLACE TASK <task_name>
  WAREHOUSE = <warehouse_name>           -- Which warehouse to use
  SCHEDULE = '<schedule_expression>'     -- When to run
  [WHEN <condition>]                     -- Optional: conditional execution
  [AFTER <parent_task>]                  -- Optional: task chaining
AS
  <SQL_statement_or_stored_procedure>    -- What to run
;

-- Enable the task
ALTER TASK <task_name> RESUME;

-- Disable the task
ALTER TASK <task_name> SUSPEND;
```

---

### Schedule Expressions

```sql
-- ═══════════════════════════════════════════════════════════════
-- CRON-STYLE SCHEDULES
-- ═══════════════════════════════════════════════════════════════

-- Every day at 2:00 AM (UTC)
SCHEDULE = 'USING CRON 0 2 * * * UTC'

-- Every Sunday at 3:00 AM (Pacific Time)
SCHEDULE = 'USING CRON 0 3 * * SUN America/Los_Angeles'

-- Every hour at minute 15
SCHEDULE = 'USING CRON 15 * * * * UTC'

-- First day of every month at midnight
SCHEDULE = 'USING CRON 0 0 1 * * UTC'

-- Every weekday (Mon-Fri) at 9 AM
SCHEDULE = 'USING CRON 0 9 * * MON-FRI UTC'

-- ═══════════════════════════════════════════════════════════════
-- INTERVAL-BASED SCHEDULES
-- ═══════════════════════════════════════════════════════════════

-- Every 5 minutes
SCHEDULE = '5 MINUTE'

-- Every 1 hour
SCHEDULE = '1 HOUR'

-- Every 1 day
SCHEDULE = '1 DAY'
```

---

### Real-World Task: Daily Feature Engineering

```sql
-- ═══════════════════════════════════════════════════════════════
-- TASK 1: COMPUTE RFM FEATURES DAILY
-- ═══════════════════════════════════════════════════════════════

CREATE OR REPLACE TASK TASK_COMPUTE_RFM_FEATURES
  WAREHOUSE = CHURN_WH
  SCHEDULE = 'USING CRON 0 2 * * * UTC'  -- Daily at 2 AM UTC
  COMMENT = 'Compute RFM features for all customers daily'
AS
  CALL SP_COMPUTE_RFM_FEATURES();  -- Stored procedure we'll create
;

-- Enable the task
ALTER TASK TASK_COMPUTE_RFM_FEATURES RESUME;

-- Check task status
SHOW TASKS LIKE 'TASK_COMPUTE_RFM_FEATURES';

-- View task history
SELECT *
FROM TABLE(INFORMATION_SCHEMA.TASK_HISTORY(
  SCHEDULED_TIME_RANGE_START => DATEADD('day', -7, CURRENT_TIMESTAMP()),
  TASK_NAME => 'TASK_COMPUTE_RFM_FEATURES'
))
ORDER BY SCHEDULED_TIME DESC;
```

---

### Task Chaining (DAG - Directed Acyclic Graph)

```sql
-- ═══════════════════════════════════════════════════════════════
-- COMPLETE ML PIPELINE WITH TASK DEPENDENCIES
-- ═══════════════════════════════════════════════════════════════

-- ┌─────────────────────────────────────────────────────┐
-- │ DAG (Dependency Graph):                             │
-- │                                                      │
-- │  TASK_1_COMPUTE_RFM                                 │
-- │         ↓                                            │
-- │  TASK_2_CREATE_LABELS                               │
-- │         ↓                                            │
-- │  TASK_3_RETRAIN_MODEL (weekly only)                 │
-- │         ↓                                            │
-- │  TASK_4_BATCH_PREDICT                               │
-- └─────────────────────────────────────────────────────┘

-- ═══════════════════════════════════════════════════════
-- ROOT TASK: Compute Features (runs daily)
-- ═══════════════════════════════════════════════════════
CREATE OR REPLACE TASK TASK_1_COMPUTE_RFM
  WAREHOUSE = CHURN_WH
  SCHEDULE = 'USING CRON 0 2 * * * UTC'
AS
  CALL SP_COMPUTE_RFM_FEATURES();

-- ═══════════════════════════════════════════════════════
-- CHILD TASK 2: Create Labels (after RFM)
-- ═══════════════════════════════════════════════════════
CREATE OR REPLACE TASK TASK_2_CREATE_LABELS
  WAREHOUSE = CHURN_WH
  AFTER TASK_1_COMPUTE_RFM  -- Waits for parent to finish
AS
  CALL SP_CREATE_CHURN_LABELS();

-- ═══════════════════════════════════════════════════════
-- CHILD TASK 3: Retrain Model (weekly on Sundays)
-- ═══════════════════════════════════════════════════════
CREATE OR REPLACE TASK TASK_3_RETRAIN_MODEL
  WAREHOUSE = CHURN_WH
  AFTER TASK_2_CREATE_LABELS
  WHEN DAYOFWEEK(CURRENT_TIMESTAMP()) = 0  -- Sunday only
AS
  CALL SP_RETRAIN_CHURN_MODEL('latest');

-- ═══════════════════════════════════════════════════════
-- CHILD TASK 4: Batch Predictions (daily)
-- ═══════════════════════════════════════════════════════
CREATE OR REPLACE TASK TASK_4_BATCH_PREDICT
  WAREHOUSE = CHURN_WH
  AFTER TASK_2_CREATE_LABELS  -- After labels (not model, runs daily)
AS
  CALL SP_PREDICT_CHURN_BATCH(10000, 'latest');

-- ═══════════════════════════════════════════════════════
-- ENABLE TASKS (IMPORTANT: Enable child tasks first!)
-- ═══════════════════════════════════════════════════════
ALTER TASK TASK_4_BATCH_PREDICT RESUME;    -- Child
ALTER TASK TASK_3_RETRAIN_MODEL RESUME;    -- Child
ALTER TASK TASK_2_CREATE_LABELS RESUME;    -- Child
ALTER TASK TASK_1_COMPUTE_RFM RESUME;      -- Parent (start DAG)

-- ═══════════════════════════════════════════════════════
-- MONITOR TASK EXECUTIONS
-- ═══════════════════════════════════════════════════════
SELECT 
    NAME,
    STATE,
    SCHEDULED_TIME,
    COMPLETED_TIME,
    DATEDIFF('second', SCHEDULED_TIME, COMPLETED_TIME) AS DURATION_SECONDS,
    ERROR_MESSAGE
FROM TABLE(INFORMATION_SCHEMA.TASK_HISTORY(
    SCHEDULED_TIME_RANGE_START => DATEADD('day', -1, CURRENT_TIMESTAMP())
))
WHERE NAME LIKE 'TASK_%'
ORDER BY SCHEDULED_TIME DESC;
```

**Expected Output:**
```
┌──────────────────────┬──────────┬─────────────────────┬──────────────────┬──────────┐
│ NAME                 │ STATE    │ SCHEDULED_TIME      │ DURATION_SECONDS │ ERROR    │
├──────────────────────┼──────────┼─────────────────────┼──────────────────┼──────────┤
│ TASK_4_BATCH_PREDICT │ SUCCEEDED│ 2024-01-18 02:05:30 │ 12               │ NULL     │
│ TASK_2_CREATE_LABELS │ SUCCEEDED│ 2024-01-18 02:03:15 │ 8                │ NULL     │
│ TASK_1_COMPUTE_RFM   │ SUCCEEDED│ 2024-01-18 02:00:00 │ 185              │ NULL     │
└──────────────────────┴──────────┴─────────────────────┴──────────────────┴──────────┘
```

---

## 7.5 Streams - Change Data Capture (CDC)

### What are Streams?

**Definition:** Streams capture **changes** (inserts, updates, deletes) to a table. They enable **event-driven processing** instead of scheduled batch processing.

**Use Case:** Process only **new customers** instead of re-scoring all 5,878 customers daily.

---

### Stream Anatomy

```sql
-- Create stream on RFM_FEATURES table
CREATE OR REPLACE STREAM STREAM_RFM_FEATURES
ON TABLE RFM_FEATURES
COMMENT = 'Captures new/updated customer features';

-- Check stream contents
SELECT * FROM STREAM_RFM_FEATURES;

-- Columns added by stream:
-- - METADATA$ACTION: INSERT, UPDATE, DELETE
-- - METADATA$ISUPDATE: TRUE/FALSE
-- - METADATA$ROW_ID: Unique row identifier
```

---

### Stream + Task Pattern (Event-Driven Predictions)

```sql
-- ═══════════════════════════════════════════════════════════════
-- EVENT-DRIVEN PREDICTIONS WITH STREAMS
-- ═══════════════════════════════════════════════════════════════

-- Step 1: Create stream on RFM_FEATURES
CREATE OR REPLACE STREAM STREAM_RFM_FEATURES
ON TABLE RFM_FEATURES;

-- Step 2: Create stored procedure to process stream
CREATE OR REPLACE PROCEDURE SP_PROCESS_NEW_CUSTOMERS()
RETURNS STRING
LANGUAGE PYTHON
RUNTIME_VERSION = '3.11'
PACKAGES = ('snowflake-snowpark-python')
HANDLER = 'process_new_customers'
AS
$$
def process_new_customers(session):
    from snowflake.snowpark.functions import col, current_timestamp, lit
    
    # Read new/updated customers from stream
    df_stream = session.table("STREAM_RFM_FEATURES")
    
    # Filter for inserts/updates only (ignore deletes)
    df_new = df_stream.filter(
        col("METADATA$ACTION").in_(["INSERT", "UPDATE"])
    )
    
    num_new = df_new.count()
    
    if num_new == 0:
        return "No new customers to process"
    
    # Generate predictions for new customers only
    df_predictions = df_new.with_columns([
        "PREDICTED_CHURN",
        "PREDICTED_CHURN_PROBABILITY",
        "PREDICTION_TIMESTAMP"
    ], [
        when(col("RECENCY") > 90, lit(1)).otherwise(lit(0)),
        when(col("RECENCY") > 90, lit(0.75)).otherwise(lit(0.25)),
        current_timestamp()
    ])
    
    # Save predictions (append mode)
    df_predictions.select(
        "CUSTOMER_ID",
        "PREDICTED_CHURN",
        "PREDICTED_CHURN_PROBABILITY",
        "PREDICTION_TIMESTAMP"
    ).write.mode("append").save_as_table("CHURN_PREDICTIONS")
    
    return f"Processed {num_new} new customers"
$$;

-- Step 3: Create task that runs when stream has data
CREATE OR REPLACE TASK TASK_PROCESS_NEW_CUSTOMERS
  WAREHOUSE = CHURN_WH
  SCHEDULE = '5 MINUTE'  -- Check every 5 minutes
  WHEN SYSTEM$STREAM_HAS_DATA('STREAM_RFM_FEATURES')  -- Only run if stream has data
AS
  CALL SP_PROCESS_NEW_CUSTOMERS();

-- Enable task
ALTER TASK TASK_PROCESS_NEW_CUSTOMERS RESUME;

-- ═══════════════════════════════════════════════════════════════
-- SIMULATE NEW DATA
-- ═══════════════════════════════════════════════════════════════

-- Insert new customer
INSERT INTO RFM_FEATURES (CUSTOMER_ID, RECENCY, FREQUENCY, MONETARY, RFM_SCORE)
VALUES ('C99999', 30, 5, 1200, 12);

-- Check stream (should have 1 row)
SELECT * FROM STREAM_RFM_FEATURES;

-- Wait 5 minutes, task will automatically run
-- Check predictions
SELECT * FROM CHURN_PREDICTIONS WHERE CUSTOMER_ID = 'C99999';
```

---

## 7.6 Complete Stored Procedure: Model Retraining

```python
# ═══════════════════════════════════════════════════════════════
# FILE: src/04_automation_pipeline/sp_retrain_model.py
# PURPOSE: Automated model retraining with A/B testing
# ═══════════════════════════════════════════════════════════════

from snowflake.snowpark import Session
from snowflake.snowpark.functions import col, when, lit, sum as sum_, count
import json

def retrain_churn_model(
    session: Session,
    train_split: float = 0.75,
    min_samples: int = 1000,
    auto_promote: bool = True
) -> str:
    """
    Retrain churn prediction model with production safeguards.
    
    Workflow:
    1. Load latest RFM features
    2. Create churn labels
    3. Train/test split
    4. Train new XGBoost model
    5. Evaluate performance
    6. Compare to current production model
    7. Auto-promote if better (optional)
    8. Register to model registry
    
    Args:
        session: Snowpark session
        train_split: Train/test split ratio (default 0.75)
        min_samples: Minimum samples required for training
        auto_promote: Automatically promote if better than production
    
    Returns:
        JSON summary of training results
    """
    
    import time
    from datetime import datetime
    start_time = time.time()
    
    try:
        print("═" * 70)
        print("AUTOMATED MODEL RETRAINING PIPELINE")
        print("═" * 70)
        
        # ═══════════════════════════════════════════════════════
        # STEP 1: DATA PREPARATION
        # ═══════════════════════════════════════════════════════
        print("\n[1/7] Loading and preparing data...")
        
        df_features = session.table("RFM_FEATURES")
        
        # Create churn labels
        df_labeled = df_features.with_column(
            "CHURNED",
            when(col("RECENCY") > 90, lit(1)).otherwise(lit(0))
        )
        
        # Define features
        feature_cols = [
            "RECENCY", "FREQUENCY", "MONETARY",
            "AVG_ORDER_VALUE", "MAX_ORDER_VALUE",
            "TOTAL_ITEMS_PURCHASED", "AVG_ITEMS_PER_ORDER",
            "UNIQUE_PRODUCTS", "CUSTOMER_LIFETIME_DAYS",
            "AVG_DAYS_BETWEEN_PURCHASES", "REVENUE_PER_DAY",
            "PURCHASE_FREQUENCY_PER_MONTH", "AVG_PRICE_PER_ITEM",
            "R_SCORE", "F_SCORE", "M_SCORE", "RFM_SCORE",
            "REVENUE_PER_TRANSACTION", "MAX_ITEMS_IN_ORDER"
        ]
        
        # Clean data
        df_clean = df_labeled.dropna(subset=feature_cols + ["CHURNED"])
        
        total_samples = df_clean.count()
        
        # Validation: Check minimum samples
        if total_samples < min_samples:
            raise ValueError(
                f"Insufficient training data: {total_samples} samples "
                f"(minimum required: {min_samples})"
            )
        
        print(f"   ✓ Loaded {total_samples:,} samples with {len(feature_cols)} features")
        
        # ═══════════════════════════════════════════════════════
        # STEP 2: TRAIN/TEST SPLIT
        # ═══════════════════════════════════════════════════════
        print(f"\n[2/7] Creating train/test split ({train_split:.0%}/{1-train_split:.0%})...")
        
        from snowflake.snowpark.functions import uniform
        
        df_split = df_clean.with_column(
            "SPLIT",
            when(uniform(lit(0), lit(1), lit(42)) < train_split, lit("TRAIN"))
            .otherwise(lit("TEST"))
        )
        
        df_train = df_split.filter(col("SPLIT") == "TRAIN")
        df_test = df_split.filter(col("SPLIT") == "TEST")
        
        train_count = df_train.count()
        test_count = df_test.count()
        
        print(f"   ✓ Training set: {train_count:,} samples")
        print(f"   ✓ Test set: {test_count:,} samples")
        
        # ═══════════════════════════════════════════════════════
        # STEP 3: TRAIN MODEL
        # ═══════════════════════════════════════════════════════
        print(f"\n[3/7] Training XGBoost model...")
        
        from snowflake.ml.modeling.xgboost import XGBClassifier
        
        model = XGBClassifier(
            n_estimators=100,
            max_depth=6,
            learning_rate=0.1,
            scale_pos_weight=2.0,
            random_state=42
        )
        
        train_start = time.time()
        model.fit(df_train, feature_cols, "CHURNED")
        train_time = time.time() - train_start
        
        print(f"   ✓ Model trained in {train_time:.2f} seconds")
        
        # ═══════════════════════════════════════════════════════
        # STEP 4: EVALUATE MODEL
        # ═══════════════════════════════════════════════════════
        print(f"\n[4/7] Evaluating model performance...")
        
        # Generate predictions
        df_predictions = model.predict(df_test, feature_cols)
        
        # Calculate metrics
        from sklearn.metrics import accuracy_score, precision_score, recall_score, f1_score
        
        y_true = df_test.select("CHURNED").to_pandas()["CHURNED"]
        y_pred = df_predictions.select("PREDICTION").to_pandas()["PREDICTION"]
        
        metrics = {
            "accuracy": float(accuracy_score(y_true, y_pred)),
            "precision": float(precision_score(y_true, y_pred, zero_division=0)),
            "recall": float(recall_score(y_true, y_pred, zero_division=0)),
            "f1_score": float(f1_score(y_true, y_pred, zero_division=0))
        }
        
        print(f"   ✓ Accuracy:  {metrics['accuracy']:.4f}")
        print(f"   ✓ Precision: {metrics['precision']:.4f}")
        print(f"   ✓ Recall:    {metrics['recall']:.4f}")
        print(f"   ✓ F1-Score:  {metrics['f1_score']:.4f}")
        
        # ═══════════════════════════════════════════════════════
        # STEP 5: COMPARE TO PRODUCTION MODEL
        # ═══════════════════════════════════════════════════════
        print(f"\n[5/7] Comparing to production model...")
        
        # Get current production model metrics
        prod_metrics_query = """
            SELECT 
                VERSION,
                TAGS:metrics:f1_score::FLOAT AS F1_SCORE
            FROM MODEL_REGISTRY
            WHERE MODEL_NAME = 'CHURN_PREDICTION_MODEL'
              AND TAGS:status::STRING = 'PRODUCTION'
            ORDER BY CREATED_AT DESC
            LIMIT 1
        """
        
        prod_result = session.sql(prod_metrics_query).collect()
        
        if prod_result:
            prod_version = prod_result[0]["VERSION"]
            prod_f1 = prod_result[0]["F1_SCORE"]
            
            improvement = ((metrics['f1_score'] - prod_f1) / prod_f1) * 100
            
            print(f"   Current Production: v{prod_version} (F1: {prod_f1:.4f})")
            print(f"   New Model:          (F1: {metrics['f1_score']:.4f})")
            print(f"   Improvement:        {improvement:+.2f}%")
            
            is_better = metrics['f1_score'] > prod_f1
        else:
            print(f"   No production model found (first training)")
            is_better = True
            prod_version = None
        
        # ═══════════════════════════════════════════════════════
        # STEP 6: VERSION AND REGISTER MODEL
        # ═══════════════════════════════════════════════════════
        print(f"\n[6/7] Registering model to registry...")
        
        # Generate new version
        version_query = """
            SELECT MAX(VERSION) AS LATEST_VERSION
            FROM MODEL_REGISTRY
            WHERE MODEL_NAME = 'CHURN_PREDICTION_MODEL'
        """
        
        latest_result = session.sql(version_query).collect()
        
        if latest_result and latest_result[0]["LATEST_VERSION"]:
            latest_version = latest_result[0]["LATEST_VERSION"]
            # Increment patch version (e.g., 1.4.0 → 1.4.1)
            major, minor, patch = map(int, latest_version.split('.'))
            new_version = f"{major}.{minor}.{patch + 1}"
        else:
            new_version = "1.0.0"
        
        # Determine status
        if auto_promote and is_better:
            status = "PRODUCTION"
            print(f"   🚀 Auto-promoting to PRODUCTION")
        else:
            status = "STAGING"
            print(f"   📦 Registering as STAGING")
        
        # Save model metadata
        model_metadata = {
            "version": new_version,
            "status": status,
            "trained_at": datetime.now().isoformat(),
            "training_samples": train_count,
            "test_samples": test_count,
            "metrics": metrics,
            "hyperparameters": {
                "n_estimators": 100,
                "max_depth": 6,
                "learning_rate": 0.1,
                "scale_pos_weight": 2.0
            }
        }
        
        # Insert into registry
        insert_query = f"""
            INSERT INTO MODEL_REGISTRY (
                MODEL_NAME, VERSION, TAGS, CREATED_AT
            )
            VALUES (
                'CHURN_PREDICTION_MODEL',
                '{new_version}',
                PARSE_JSON('{json.dumps(model_metadata)}'),
                CURRENT_TIMESTAMP()
            )
        """
        
        session.sql(insert_query).collect()
        
        print(f"   ✓ Model registered: v{new_version} ({status})")
        
        # ═══════════════════════════════════════════════════════
        # STEP 7: UPDATE PRODUCTION POINTER (if promoted)
        # ═══════════════════════════════════════════════════════
        if status == "PRODUCTION":
            print(f"\n[7/7] Updating production pointer...")
            
            # Mark previous production as archived
            if prod_version:
                update_query = f"""
                    UPDATE MODEL_REGISTRY
                    SET TAGS = OBJECT_INSERT(TAGS, 'status', 'ARCHIVED', TRUE)
                    WHERE MODEL_NAME = 'CHURN_PREDICTION_MODEL'
                      AND VERSION = '{prod_version}'
                """
                session.sql(update_query).collect()
                print(f"   ✓ Archived previous production: v{prod_version}")
        
        # ═══════════════════════════════════════════════════════
        # SUMMARY
        # ═══════════════════════════════════════════════════════
        execution_time = time.time() - start_time
        
        summary = {
            "status": "SUCCESS",
            "new_version": new_version,
            "model_status": status,
            "metrics": metrics,
            "training": {
                "total_samples": total_samples,
                "train_samples": train_count,
                "test_samples": test_count,
                "training_time_seconds": round(train_time, 2)
            },
            "comparison": {
                "previous_version": prod_version,
                "is_better": is_better,
                "auto_promoted": (status == "PRODUCTION")
            },
            "execution_time_seconds": round(execution_time, 2)
        }
        
        print("\n" + "═" * 70)
        print("RETRAINING COMPLETE")
        print("═" * 70)
        print(f"New Model Version:  v{new_version}")
        print(f"Status:             {status}")
        print(f"F1-Score:           {metrics['f1_score']:.4f}")
        print(f"Total Time:         {execution_time:.2f}s")
        print("═" * 70)
        
        return json.dumps(summary, indent=2)
        
    except Exception as e:
        error_summary = {
            "status": "ERROR",
            "message": str(e),
            "execution_time_seconds": round(time.time() - start_time, 2)
        }
        
        print(f"\n❌ ERROR: {str(e)}")
        return json.dumps(error_summary, indent=2)
```

---

## 7.7 Production Monitoring & Alerting

### Create Monitoring Views

**Real Production Context:**
- **Model v1.4.0 Baseline**: 69.31% accuracy, 100% recall, 66.09% F1-score
- **Daily Predictions**: ~2,425 predicted churners (41.3% of 5,878 customers)
- **Alert Thresholds**: F1 < 60%, Churn rate > 60%, Task failures
- **Monitoring Frequency**: Real-time dashboards, daily reports, weekly reviews

```sql
-- ═══════════════════════════════════════════════════════════════
-- PRODUCTION MONITORING VIEWS
-- ═══════════════════════════════════════════════════════════════

-- View 1: Model Performance Tracking
-- Tracks all model versions with performance metrics
-- Expected: v1.4.0 (PRODUCTION), v1.3.0 (ARCHIVED), v1.2.0 (ARCHIVED)
CREATE OR REPLACE VIEW VW_MODEL_PERFORMANCE_HISTORY AS
SELECT 
    MODEL_NAME,
    VERSION,
    TAGS:status::STRING AS STATUS,
    TAGS:metrics:accuracy::FLOAT AS ACCURACY,
    TAGS:metrics:precision::FLOAT AS PRECISION,
    TAGS:metrics:recall::FLOAT AS RECALL,
    TAGS:metrics:f1_score::FLOAT AS F1_SCORE,
    TAGS:training:total_samples::INT AS TRAINING_SAMPLES,
    CREATED_AT,
    -- Performance change from previous version
    LAG(TAGS:metrics:f1_score::FLOAT) OVER (ORDER BY CREATED_AT) AS PREV_F1_SCORE,
    TAGS:metrics:f1_score::FLOAT - LAG(TAGS:metrics:f1_score::FLOAT) OVER (ORDER BY CREATED_AT) AS F1_IMPROVEMENT
FROM MODEL_REGISTRY
WHERE MODEL_NAME = 'CHURN_PREDICTION_MODEL'
ORDER BY CREATED_AT DESC;

-- Example output:
-- VERSION  | STATUS     | F1_SCORE | PREV_F1_SCORE | F1_IMPROVEMENT
-- v1.4.0   | PRODUCTION | 0.6609   | 0.6520        | +0.0089
-- v1.3.0   | ARCHIVED   | 0.6520   | 0.6301        | +0.0219
-- v1.2.0   | ARCHIVED   | 0.6301   | NULL          | NULL

-- View 2: Daily Prediction Statistics
CREATE OR REPLACE VIEW VW_DAILY_PREDICTION_STATS AS
SELECT 
    DATE(PREDICTION_TIMESTAMP) AS PREDICTION_DATE,
    MODEL_VERSION,
    COUNT(*) AS TOTAL_PREDICTIONS,
    SUM(PREDICTED_CHURN) AS PREDICTED_CHURNERS,
    AVG(PREDICTED_CHURN_PROBABILITY) AS AVG_CHURN_PROB,
    SUM(PREDICTED_CHURN) / COUNT(*) AS CHURN_RATE
FROM CHURN_PREDICTIONS
GROUP BY DATE(PREDICTION_TIMESTAMP), MODEL_VERSION
ORDER BY PREDICTION_DATE DESC;

-- View 3: Task Execution Monitoring
CREATE OR REPLACE VIEW VW_TASK_MONITORING AS
SELECT 
    NAME AS TASK_NAME,
    STATE,
    SCHEDULED_TIME,
    COMPLETED_TIME,
    DATEDIFF('second', SCHEDULED_TIME, COMPLETED_TIME) AS DURATION_SECONDS,
    ERROR_CODE,
    ERROR_MESSAGE
FROM TABLE(INFORMATION_SCHEMA.TASK_HISTORY(
    SCHEDULED_TIME_RANGE_START => DATEADD('day', -7, CURRENT_TIMESTAMP())
))
WHERE NAME LIKE 'TASK_%'
ORDER BY SCHEDULED_TIME DESC;
```

---

### Alerting Stored Procedure

```sql
CREATE OR REPLACE PROCEDURE SP_SEND_ALERTS()
RETURNS STRING
LANGUAGE PYTHON
RUNTIME_VERSION = '3.11'
PACKAGES = ('snowflake-snowpark-python')
HANDLER = 'send_alerts'
AS
$$
def send_alerts(session):
    """Send alerts for production issues."""
    
    from snowflake.snowpark.functions import col
    
    alerts = []
    
    # Check 1: Failed tasks in last 24 hours
    failed_tasks = session.sql("""
        SELECT COUNT(*) AS FAILED_COUNT
        FROM VW_TASK_MONITORING
        WHERE STATE = 'FAILED'
          AND SCHEDULED_TIME > DATEADD('hour', -24, CURRENT_TIMESTAMP())
    """).collect()[0]["FAILED_COUNT"]
    
    if failed_tasks > 0:
        alerts.append(f"⚠️ {failed_tasks} task(s) failed in last 24 hours")
    
    # Check 2: Model performance degradation
    recent_f1 = session.sql("""
        SELECT TAGS:metrics:f1_score::FLOAT AS F1_SCORE
        FROM MODEL_REGISTRY
        WHERE MODEL_NAME = 'CHURN_PREDICTION_MODEL'
          AND TAGS:status::STRING = 'PRODUCTION'
        ORDER BY CREATED_AT DESC
        LIMIT 1
    """).collect()
    
    if recent_f1 and recent_f1[0]["F1_SCORE"] < 0.60:
        alerts.append(f"⚠️ Model F1-Score below threshold: {recent_f1[0]['F1_SCORE']:.4f}")
    
    # Check 3: Sudden spike in churn rate
    recent_churn_rate = session.sql("""
        SELECT AVG_CHURN_PROB
        FROM VW_DAILY_PREDICTION_STATS
        ORDER BY PREDICTION_DATE DESC
        LIMIT 1
    """).collect()
    
    if recent_churn_rate and recent_churn_rate[0]["AVG_CHURN_PROB"] > 0.60:
        alerts.append(f"⚠️ Churn rate spike: {recent_churn_rate[0]['AVG_CHURN_PROB']:.2%}")
    
    # Send alerts (integrate with email/Slack/PagerDuty)
    if alerts:
        message = "\n".join(alerts)
        # In production: send_email(message) or send_slack(message)
        return f"ALERTS TRIGGERED:\n{message}"
    else:
        return "No alerts - all systems healthy"
$$;
```

---

## 7.8 Complete Production Deployment Checklist

```
✅ PRODUCTION READINESS CHECKLIST
═══════════════════════════════════════════════════════════════

**THIS PROJECT STATUS (November 2025):**

📊 DATA PIPELINE
  ✅ Raw data ingested: 805,549 transactions → 392,669 clean rows
  ✅ Data quality: Cancellations filtered, nulls handled, QUANTITY*PRICE validated
  ✅ Feature engineering: 19 features computed for 5,878 customers
  ✅ Tasks scheduled: Daily @ 2 AM (TASK_1_COMPUTE_RFM)
  ✅ Incremental processing: Streams on RAW_ONLINE_RETAIL

🤖 ML PIPELINE
  ✅ Model v1.4.0 trained: 69.31% acc, 100% recall, 66.09% F1
  ✅ Business metrics: $327.5K net benefit, $3.93M annual ROI
  ✅ Model registry: Semantic versioning (v1.0.0 → v1.4.0)
  ✅ Automated retraining: Weekly (TASK_3_RETRAIN_MODEL, Sundays @ 3 AM)
  ✅ Rollback tested: Previous versions archived, restorable

🚀 INFERENCE PIPELINE
  ✅ Batch predictions: 2,425 churners predicted (41.3% of 5,878)
  ✅ Predictions logged: CHURN_PREDICTIONS table with timestamps
  ✅ Task scheduled: Daily @ 4 AM (TASK_4_BATCH_PREDICT)
  ✅ UDF available: Stored procedure SP_PREDICT_CHURN_BATCH

📈 MONITORING & ALERTING
  ✅ Monitoring views: VW_MODEL_PERFORMANCE_HISTORY, VW_DAILY_PREDICTION_STATS
  ✅ Alert thresholds: F1 < 60%, Churn rate > 60%, Task failures
  ✅ Performance tracking: All metrics logged to MODEL_REGISTRY
  ✅ Task monitoring: VW_TASK_MONITORING for execution history

🔒 SECURITY & GOVERNANCE
  ✅ RBAC configured: CHURN_DB.CHURN_SCHEMA with proper permissions
  ✅ Warehouse isolation: CHURN_WH (XS for dev, S for production)
  ✅ Connection security: config/connection_config.json (gitignored)
  ✅ Audit logging: All predictions timestamped and versioned

📝 DOCUMENTATION
  ✅ Architecture diagram: 7-layer production system documented
  ✅ Runbook: This masterclass with troubleshooting sections
  ✅ Feature documentation: All 19 features explained with business context
  ✅ Model card: v1.4.0 metrics, confusion matrix, business impact
  ✅ README: Step-by-step setup instructions with virtual environment

---

## 7.9 Production Troubleshooting Guide

### Common Issues and Solutions

#### Issue 1: Task Execution Failures

**Symptom:**
```
ERROR: Task TASK_1_COMPUTE_RFM failed with error:
"Python Interpreter Error: ModuleNotFoundError: No module named 'snowflake.snowpark'"
```

**Cause:** Stored procedure packages not specified or incorrect runtime version.

**Solution:**
```python
# Ensure stored procedure has correct packages
CREATE OR REPLACE PROCEDURE SP_COMPUTE_RFM()
RETURNS STRING
LANGUAGE PYTHON
RUNTIME_VERSION = '3.11'  # ✅ Use 3.11, not 3.8
PACKAGES = ('snowflake-snowpark-python')  # ✅ Specify package
HANDLER = 'compute_rfm'
AS
$$
# Your code here
$$;
```

**Prevention:**
- Always specify `RUNTIME_VERSION = '3.11'`
- Include all required packages in `PACKAGES` tuple
- Test stored procedures manually before scheduling tasks

---

#### Issue 2: Model Performance Degradation

**Symptom:**
```
Model v1.5.0 F1-Score: 0.5823 (below 0.60 threshold)
Previous v1.4.0 F1-Score: 0.6609
```

**Causes:**
1. **Data drift**: Customer behavior changed (seasonality, market shifts)
2. **Data quality issues**: New nulls, outliers, schema changes
3. **Insufficient training data**: Recent data too sparse
4. **Hyperparameter mismatch**: Settings not optimal for new distribution

**Solutions:**

1. **Investigate Data Drift:**
```sql
-- Check feature distributions over time
SELECT 
    DATE_TRUNC('month', FEATURE_COMPUTED_AT) AS MONTH,
    AVG(RECENCY) AS AVG_RECENCY,
    AVG(FREQUENCY) AS AVG_FREQUENCY,
    AVG(MONETARY) AS AVG_MONETARY,
    COUNT(*) AS CUSTOMER_COUNT
FROM RFM_FEATURES
GROUP BY DATE_TRUNC('month', FEATURE_COMPUTED_AT)
ORDER BY MONTH DESC
LIMIT 6;

-- Expected: Consistent patterns (±10% variation)
-- Alert: Sudden spikes/drops (>30% change month-over-month)
```

2. **Check Data Quality:**
```sql
-- Validate feature completeness
SELECT 
    COUNT(*) AS TOTAL_CUSTOMERS,
    SUM(CASE WHEN RECENCY IS NULL THEN 1 ELSE 0 END) AS NULL_RECENCY,
    SUM(CASE WHEN FREQUENCY IS NULL THEN 1 ELSE 0 END) AS NULL_FREQUENCY,
    SUM(CASE WHEN MONETARY IS NULL THEN 1 ELSE 0 END) AS NULL_MONETARY,
    SUM(CASE WHEN RECENCY < 0 THEN 1 ELSE 0 END) AS INVALID_RECENCY
FROM RFM_FEATURES;

-- Expected: 0 nulls, 0 invalid values
-- Alert: >1% nulls or any invalid values
```

3. **Rollback to Previous Model:**
```sql
-- Revert to v1.4.0 (last known good)
UPDATE MODEL_REGISTRY
SET TAGS = OBJECT_INSERT(TAGS, 'status', 'PRODUCTION', TRUE)
WHERE MODEL_NAME = 'CHURN_PREDICTION_MODEL'
  AND VERSION = '1.4.0';

-- Archive problematic v1.5.0
UPDATE MODEL_REGISTRY
SET TAGS = OBJECT_INSERT(TAGS, 'status', 'ARCHIVED', TRUE)
WHERE MODEL_NAME = 'CHURN_PREDICTION_MODEL'
  AND VERSION = '1.5.0';
```

4. **Retrain with Adjusted Hyperparameters:**
```python
# Try more conservative settings for stability
model = XGBClassifier(
    n_estimators=150,        # Increase from 100
    max_depth=5,             # Decrease from 6 (prevent overfitting)
    learning_rate=0.05,      # Decrease from 0.1 (smoother learning)
    scale_pos_weight=2.5,    # Adjust based on current class imbalance
    min_child_weight=3,      # Add regularization
    subsample=0.8,           # Add randomness for robustness
    colsample_bytree=0.8,    # Sample features
    random_state=42
)
```

---

#### Issue 3: High False Positive Rate

**Symptom:**
```
Confusion Matrix:
  TN: 650  FP: 619  <- 48.7% False Positive Rate (too high!)
  FN: 0    TP: 201

Business Impact: Wasting 619/820 = 75.5% of retention budget
```

**Cause:** Model optimized for 100% recall (catches all churners) but sacrifices precision.

**Trade-off Decision:**
```
Current Strategy (100% recall):
✅ Catch all 201 actual churners
❌ Waste $61,900 on 619 false alarms
✅ Net benefit: $38,500

Alternative Strategy (95% recall, higher precision):
✅ Catch 191/201 churners (95%)
✅ Reduce FP to ~300 (better precision)
✅ Save $31,900 on fewer false alarms
❌ Lose 10 churners (cost: $5,000)
✅ Net benefit: $64,400 (66% better!)
```

**Solution:**

1. **Adjust Classification Threshold:**
```python
# Instead of default 0.5 threshold, use higher threshold
import numpy as np
from sklearn.metrics import precision_recall_curve

# Find optimal threshold for 95% recall
y_proba = model.predict_proba(X_test)[:, 1]
precision, recall, thresholds = precision_recall_curve(y_test, y_proba)

# Find threshold where recall ≥ 0.95
idx = np.where(recall >= 0.95)[0][-1]
optimal_threshold = thresholds[idx]

print(f"Optimal threshold: {optimal_threshold:.3f}")
print(f"Precision: {precision[idx]:.3f}")
print(f"Recall: {recall[idx]:.3f}")

# Example output:
# Optimal threshold: 0.650
# Precision: 0.720 (vs 0.644 at 0.5)
# Recall: 0.950 (vs 1.000 at 0.5)

# Apply threshold in prediction
y_pred_custom = (y_proba >= optimal_threshold).astype(int)
```

2. **Retrain with Adjusted `scale_pos_weight`:**
```python
# Current: scale_pos_weight=2.0 (heavily favor recall)
# New: Try 1.5 for better balance

model = XGBClassifier(
    n_estimators=100,
    max_depth=6,
    learning_rate=0.1,
    scale_pos_weight=1.5,  # ← Reduce from 2.0
    random_state=42
)
```

3. **Implement Multi-Tier Intervention:**
```python
# Segment predictions by confidence
df_predictions = df_predictions.with_column(
    "RISK_TIER",
    when(col("PREDICTED_CHURN_PROBABILITY") >= 0.80, lit("HIGH"))
    .when(col("PREDICTED_CHURN_PROBABILITY") >= 0.65, lit("MEDIUM"))
    .when(col("PREDICTED_CHURN_PROBABILITY") >= 0.50, lit("LOW"))
    .otherwise(lit("MINIMAL"))
)

# Different interventions by tier
# HIGH (≥80%): Premium retention offer ($100)
# MEDIUM (65-80%): Standard discount ($50)
# LOW (50-65%): Email outreach ($10)
# MINIMAL (<50%): No action (save budget)
```

---

#### Issue 4: Prediction Job Timeout

**Symptom:**
```
Task TASK_4_BATCH_PREDICT failed:
"Statement reached its statement or warehouse timeout of 3600 seconds"
```

**Cause:** Predicting on large customer base (10K+ customers) with small warehouse.

**Solutions:**

1. **Increase Warehouse Size (Quick Fix):**
```sql
-- Upgrade warehouse for prediction tasks
ALTER WAREHOUSE CHURN_WH SET WAREHOUSE_SIZE = 'SMALL';  -- From XSMALL

-- Expected improvement:
-- XSMALL: 3,600 seconds (1 hour) for 10K predictions
-- SMALL: 1,200 seconds (20 min) for 10K predictions
-- Cost increase: $0.003 → $0.006 per run (still cheap!)
```

2. **Batch Processing (Optimized):**
```python
# Process customers in batches of 1,000
import math

def predict_in_batches(session, batch_size=1000):
    df_customers = session.table("RFM_FEATURES")
    total_customers = df_customers.count()
    num_batches = math.ceil(total_customers / batch_size)
    
    for batch_num in range(num_batches):
        print(f"Processing batch {batch_num+1}/{num_batches}...")
        
        # Get batch
        df_batch = df_customers.limit(batch_size).offset(batch_num * batch_size)
        
        # Predict
        df_pred = model.predict(df_batch, feature_cols)
        
        # Save (append mode)
        df_pred.write.mode("append").save_as_table("CHURN_PREDICTIONS")
        
        print(f"   ✓ Batch {batch_num+1} complete ({batch_size} customers)")
```

3. **Optimize Feature Engineering:**
```sql
-- Create indexed view for faster predictions
CREATE OR REPLACE VIEW VW_RFM_FEATURES_OPTIMIZED AS
SELECT 
    CUSTOMER_ID,
    RECENCY, FREQUENCY, MONETARY,
    -- Pre-compute frequently used calculations
    AVG_ORDER_VALUE,
    R_SCORE, F_SCORE, M_SCORE, RFM_SCORE
FROM RFM_FEATURES
WHERE RECENCY IS NOT NULL  -- Filter early
  AND FREQUENCY > 0        -- Exclude invalid customers
  AND MONETARY > 0;

-- Cluster table for faster scans
ALTER TABLE RFM_FEATURES CLUSTER BY (CUSTOMER_ID);
```
```

---

## 7.9 Final Summary: Your Complete Snowpark ML System

### What You've Built

By completing this guide, you now have a **production-ready, enterprise-grade ML system** that includes:

```
🏗️ ARCHITECTURE
├── Data Ingestion Layer (PUT/COPY INTO, Streams)
├── Feature Engineering Layer (RFM + 19 features)
├── ML Training Layer (XGBoost with Snowpark ML)
├── Model Registry Layer (Semantic versioning)
├── Inference Layer (Batch predictions, APIs)
└── Monitoring Layer (Metrics, alerts, dashboards)

⚙️ AUTOMATION
├── TASK_1_COMPUTE_RFM (Daily @ 2 AM)
├── TASK_2_CREATE_LABELS (After TASK_1)
├── TASK_3_RETRAIN_MODEL (Weekly, Sundays)
└── TASK_4_BATCH_PREDICT (Daily @ 4 AM)

📊 DELIVERABLES
├── 5,878 customers with RFM features
├── XGBoost model (69% accuracy, 100% recall)
├── $151K net benefit, 394% ROI
├── Automated predictions for 10K customers
└── Streamlit dashboard for stakeholders

🎓 SKILLS MASTERED
├── Snowpark DataFrames (lazy/eager execution)
├── Window functions (ntile, lag, running totals)
├── Snowpark ML (XGBoost training, model registry)
├── Stored Procedures (Python in Snowflake)
├── Tasks (scheduling, DAGs, dependencies)
├── Streams (CDC, event-driven processing)
└── Production deployment patterns
```

---

### Hands-On Exercises (Use Your Real Data!)

#### Exercise 1: Feature Engineering Challenge

**Goal:** Create 3 new features that might improve model performance.

**Your Data:**
- RAW_ONLINE_RETAIL: 392,669 clean transactions
- RFM_FEATURES: 5,878 customers with 19 existing features

**Ideas to Try:**
```python
# Feature 1: Customer Consistency Score (variance in purchase amounts)
df_features = df_features.with_column(
    "PURCHASE_CONSISTENCY",
    stddev(col("QUANTITY") * col("PRICE")).over(Window.partition_by("CUSTOMER_ID"))
)

# Feature 2: Preferred Shopping Day (day of week with most purchases)
df_transactions = df_transactions.with_column(
    "DAY_OF_WEEK",
    dayofweek(col("INVOICE_DATE"))
)
df_preferred_day = df_transactions.group_by("CUSTOMER_ID", "DAY_OF_WEEK") \
    .count() \
    .group_by("CUSTOMER_ID") \
    .agg(max_(col("COUNT")).alias("MAX_PURCHASES_DAY"))

# Feature 3: Product Category Diversity (unique product types)
df_features = df_features.with_column(
    "CATEGORY_DIVERSITY",
    count_distinct(col("STOCK_CODE")).over(Window.partition_by("CUSTOMER_ID"))
)
```

**Success Metrics:**
- Does F1-score improve from 66.09%?
- Does feature appear in top 5 feature importance?
- Can you explain the business logic?

---

#### Exercise 2: Cost-Optimized Prediction Strategy

**Goal:** Reduce prediction costs while maintaining business value.

**Your Data:**
- 2,425 predicted churners (41.3% of 5,878 customers)
- Current cost: $100 retention offer per predicted churner
- Budget: $242,500 total, $61,900 wasted on false positives

**Challenge:**
Implement a 3-tier intervention strategy:

```python
# Tier 1: HIGH RISK (≥80% probability) - Premium offer ($100)
# Tier 2: MEDIUM RISK (60-80%) - Standard offer ($50)
# Tier 3: LOW RISK (50-60%) - Email only ($10)

df_tiered = df_predictions.with_column(
    "INTERVENTION_TIER",
    when(col("PREDICTED_CHURN_PROBABILITY") >= 0.80, lit("HIGH"))
    .when(col("PREDICTED_CHURN_PROBABILITY") >= 0.60, lit("MEDIUM"))
    .when(col("PREDICTED_CHURN_PROBABILITY") >= 0.50, lit("LOW"))
    .otherwise(lit("NONE"))
).with_column(
    "INTERVENTION_COST",
    when(col("INTERVENTION_TIER") == "HIGH", lit(100))
    .when(col("INTERVENTION_TIER") == "MEDIUM", lit(50))
    .when(col("INTERVENTION_TIER") == "LOW", lit(10))
    .otherwise(lit(0))
)

# Calculate new ROI
total_cost = df_tiered.agg(sum_(col("INTERVENTION_COST"))).collect()[0][0]
print(f"Total intervention cost: ${total_cost:,}")
print(f"Savings vs flat $100 offer: ${242500 - total_cost:,}")
```

**Target:**
- Reduce total cost by 30-40%
- Maintain ≥95% capture of actual churners
- Improve net benefit from $38,500 to $60,000+

---

#### Exercise 3: Data Drift Detection

**Goal:** Build automated data drift alerts.

**Your Data:**
- Current baseline: RECENCY μ=45 days, σ=30 days
- Monitor weekly for distribution changes

**Implementation:**
```sql
CREATE OR REPLACE PROCEDURE SP_CHECK_DATA_DRIFT()
RETURNS STRING
LANGUAGE PYTHON
RUNTIME_VERSION = '3.11'
PACKAGES = ('snowflake-snowpark-python', 'scipy')
HANDLER = 'check_drift'
AS
$$
def check_drift(session):
    from snowflake.snowpark.functions import avg, stddev
    from scipy.stats import ks_2samp
    
    # Get current week stats
    current = session.table("RFM_FEATURES") \
        .filter(col("FEATURE_COMPUTED_AT") >= dateadd('day', lit(-7), current_date())) \
        .select("RECENCY").to_pandas()
    
    # Get baseline (last month)
    baseline = session.table("RFM_FEATURES") \
        .filter(col("FEATURE_COMPUTED_AT").between(
            dateadd('day', lit(-37), current_date()),
            dateadd('day', lit(-7), current_date())
        )) \
        .select("RECENCY").to_pandas()
    
    # Kolmogorov-Smirnov test for distribution change
    statistic, p_value = ks_2samp(current['RECENCY'], baseline['RECENCY'])
    
    if p_value < 0.05:  # Significant drift detected
        return f"⚠️ DATA DRIFT DETECTED: p={p_value:.4f} (statistic={statistic:.4f})"
    else:
        return f"✅ No drift detected: p={p_value:.4f}"
$$;

-- Schedule weekly
CREATE OR REPLACE TASK TASK_CHECK_DRIFT
    WAREHOUSE = CHURN_WH
    SCHEDULE = 'USING CRON 0 9 * * MON America/New_York'  -- Monday 9 AM
AS
    CALL SP_CHECK_DATA_DRIFT();
```

**Alert Thresholds:**
- p-value < 0.05: Investigate (potential drift)
- p-value < 0.01: Retrain model (significant drift)
- Mean shift >20%: Red alert (major change)

---

#### Exercise 4: A/B Testing Framework

**Goal:** Compare two models in production.

**Scenario:**
- Model A (v1.4.0): Current production (69.31% acc, 100% recall)
- Model B (v1.5.0): New candidate (72.15% acc, 92% recall)

**Implementation:**
```python
import random

def predict_with_ab_test(session, customer_ids, model_a, model_b, b_traffic=0.20):
    """
    Route 20% of traffic to Model B, 80% to Model A.
    """
    
    df_customers = session.table("RFM_FEATURES") \
        .filter(col("CUSTOMER_ID").in_(customer_ids))
    
    # Assign model variant (deterministic by customer ID for consistency)
    df_customers = df_customers.with_column(
        "MODEL_VARIANT",
        when(hash_(col("CUSTOMER_ID")) % 100 < 20, lit("B"))  # 20% to B
        .otherwise(lit("A"))  # 80% to A
    )
    
    # Predict with both models
    df_pred_a = model_a.predict(df_customers.filter(col("MODEL_VARIANT") == "A"), feature_cols)
    df_pred_b = model_b.predict(df_customers.filter(col("MODEL_VARIANT") == "B"), feature_cols)
    
    # Combine results
    df_combined = df_pred_a.union(df_pred_b)
    
    # Log to tracking table
    df_combined.write.mode("append").save_as_table("AB_TEST_PREDICTIONS")
    
    return df_combined

# After 1 week, evaluate
results_query = """
SELECT 
    MODEL_VARIANT,
    COUNT(*) AS PREDICTIONS,
    SUM(PREDICTED_CHURN) AS PREDICTED_CHURNERS,
    AVG(PREDICTED_CHURN_PROBABILITY) AS AVG_PROB
FROM AB_TEST_PREDICTIONS
WHERE PREDICTION_TIMESTAMP >= DATEADD('day', -7, CURRENT_TIMESTAMP())
GROUP BY MODEL_VARIANT
"""

# Winner criteria:
# - Higher precision (fewer false positives = cost savings)
# - Maintained recall ≥90% (catch most churners)
# - Statistical significance (p < 0.05)
```

**Evaluation Metrics:**
- Cost per correct prediction
- False positive rate (wasted budget)
- Business impact (net benefit)
- User experience (if applicable)

---

### Next Steps: Advanced Topics

Now that you've mastered the fundamentals, explore:

1. **Advanced ML**
   - Hyperparameter tuning with Optuna (Bayesian optimization)
   - Ensemble models (stacking, blending, voting classifiers)
   - Deep learning with TensorFlow/PyTorch in Snowpark
   - Time series forecasting (Prophet, LSTM for seasonal patterns)
   - Anomaly detection (Isolation Forest for fraud detection)

2. **Feature Engineering**
   - Feature Store patterns (centralized feature repository)
   - Automated feature discovery (featuretools, tsfresh)
   - Feature importance analysis (SHAP values, permutation importance)
   - Dimensionality reduction (PCA, t-SNE for visualization)
   - Feature interaction terms (polynomial features, target encoding)

3. **Production Hardening**
   - A/B testing frameworks (multi-armed bandits, Thompson sampling)
   - Canary deployments (gradual rollout with automatic rollback)
   - Model explainability (SHAP values, LIME, decision trees)
   - Bias detection and mitigation (fairness metrics, reweighting)
   - Model performance monitoring (data drift, concept drift, prediction drift)

4. **Integration**
   - REST APIs with FastAPI (real-time predictions)
   - Streamlit for interactive apps (dashboards, model comparisons)
   - dbt for data transformation (SQL-based feature engineering)
   - Apache Airflow for orchestration (complex DAGs, retries)
   - Snowflake Notifications (webhook alerts for task failures)

---

## 🎉 CONGRATULATIONS!

You've completed the **Snowpark & Machine Learning Masterclass**! You now have the skills to:

✅ Build end-to-end ML pipelines in Snowflake  
✅ Deploy production-grade ML systems  
✅ Automate data engineering workflows  
✅ Deliver business value with predictive analytics  

**You are now a Snowpark expert!** 🚀
