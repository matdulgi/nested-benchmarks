# Benchmark Survey for Nested Data Processing

Survey of existing benchmarks and datasets for evaluating nested data processing performance,
specifically for flat-read vs unnest approaches on nested Parquet data.

## Requirements

The ideal benchmark for our use case should have:
- Structs containing arrays of structs (2-3+ levels deep)
- Queries that access fields inside nested arrays (where unnest vs flat-read performance differs)
- Publicly available data and/or data generators
- Reproducible and well-documented

---

## Benchmarks Considered

### 1. JsonBENCH (ClickHouse)

- **Source:** https://github.com/ClickHouse/JSONBench
- **Data:** 1 billion Bluesky social media events in NDJSON format
- **Schema:** Polymorphic JSON with `kind`, `did`, `time_us`, `commit.{operation, collection, record}`
- **Queries:** 5 analytical queries (GROUP BY, COUNT DISTINCT, timestamp extraction)
- **Nesting depth:** 1 level (commit.operation, commit.collection) - no arrays of structs
- **Data availability:** Public S3 bucket, subsets from 1M to 1B rows
- **Verdict:** NOT SUITABLE. The data is essentially flat with JSON field extraction. No array nesting, no struct arrays. The queries test JSON parsing performance, not nested columnar access. None of the 5 queries touch deeply nested or array fields.

### 2. RealNest (CWI / DuckDB team)

- **Source:** https://github.com/cwida/RealNest
- **Paper:** RealNest - A Collection of Nested Data from Real-World Datasets
- **Data:** 28 tables from 9 real-world sources (Amazon Berkeley Objects, AWS Blockchain, CORD-19, CERN, GitHub Archive, OpenStreetMap, Twitter, etc.)
- **Schema:** Mixed - uses list, struct, and map types. Struct columns slightly more common than list columns.
- **Queries:** None provided - dataset collection only
- **Nesting depth:** Varies by table, real-world nesting patterns
- **Data availability:** Static .jsonl.gz files (64K and 640K row versions), sample data (1024 rows per table) on GitHub, full dataset from CWI website
- **Verdict:** PROMISING as a data source. Real-world nested schemas are valuable for validating flat-read on diverse structures. However, no benchmark queries are provided - we would need to write our own. Good complement to synthetic/TPC-H data.

### 3. Scalable Querying of Nested Data - Smith et al. (VLDB 2021)

- **Paper:** "Scalable Querying of Nested Data" by Jaclyn Smith, Michael Benedikt, Milos Nikolic, Amir Shaikhha
- **Publication:** PVLDB Vol. 14, No. 3, pages 445-457, 2021
- **Data:** Two benchmark suites:
  1. Nested TPC-H variant with nesting levels 0-4 (Lineitem -> Orders -> Customer -> Nation -> Region)
  2. Biomedical dataset (International Cancer Genome Consortium / ICGC)
- **Queries:** TPC-H variant queries in "narrow" (with projection at each level) and "wide" (all attributes) variants
- **Nesting depth:** 0-4 levels systematically tested
- **Data availability:** Dataset generation described in paper; specific download links unclear
- **Systems tested:** SparkSQL, Standard, Shred, Unshred methods
- **Verdict:** HIGHLY RELEVANT. Closest to our existing TPC-H nested setup but with more systematic query design across nesting levels. The narrow/wide query variants directly test projection pushdown. Worth investigating further for query design inspiration.

### 4. XMark XML Benchmark (CWI, VLDB 2002)

- **Source:** https://projects.cwi.nl/xmark/downloads.html
- **Paper:** "XMark: A Benchmark for XML Data Management" by Albrecht Schmidt, Florian Waas
- **Data:** XML document modeled after an internet auction site (person, open/closed auctions, items, categories)
- **Queries:** 20 XQuery benchmark queries covering exact match, ordered access, XPath, references, joins, missing elements, complex result construction
- **Nesting depth:** Hierarchical XML tree (multiple levels)
- **Data availability:** XMLgen tool (public domain) for multiple platforms, pre-made 100MB XML document (38MB gzipped)
- **Verdict:** PARTIALLY RELEVANT. Classic benchmark with well-designed queries, but XML-oriented. Would require significant adaptation: XML -> nested Parquet conversion, XQuery -> SQL translation. The auction domain is different from TPC-H but the query patterns (hierarchical traversal, nested joins) are interesting.

### 5. Dremel (Google, VLDB 2010)

- **Paper:** "Dremel: Interactive Analysis of Web-Scale Datasets" - foundational columnar nested storage paper
- **Data:** Web-scale nested protocol buffer records (proprietary Google data)
- **Queries:** Q5 (top-20 from trillion-row table, 4.2TB), Q6 (1TB+ scan)
- **Nesting depth:** Not explicitly specified
- **Data availability:** Proprietary (Google internal). Concepts now in BigQuery and Apache Parquet.
- **Verdict:** NOT USABLE. Foundational for understanding nested columnar storage, but no public data or reproducible benchmark. Relevant as background reference only.

### 6. HEP ADL Benchmark (VLDB Journal 2025)

- **Paper:** "The Status-Quo in Nested Data Processing for High-Energy Physics"
- **Data:** High-energy physics event data with nested particle arrays
- **Queries:** 8 high-level query patterns: transformations/filters on individual events, then aggregations. Tests projection pushdown into structs, selective field access.
- **Nesting depth:** Nested arrays (events containing particle arrays)
- **Data availability:** Domain-specific physics data
- **Verdict:** INTERESTING QUERY PATTERNS. The two-phase query pattern (filter nested arrays, then aggregate) is directly relevant to flat-read. However, the physics domain makes it less general. The query patterns could inspire custom queries on other datasets.

### 7. UniBench (Multi-Model Benchmark)

- **Source:** https://github.com/HY-UDBMS/UniBench
- **Paper:** "UniBench: A Benchmark for Multi-model Database Management Systems"
- **Data:** Social commerce application using LDBC dataset, DBpedia, Amazon product data
- **Queries:** 10 complex multi-model queries
- **Nesting depth:** Mixed (JSON nested objects in multi-model context)
- **Data availability:** GitHub repository, scale factors SF1/SF10/SF30
- **Systems tested:** ArangoDB, OrientDB, AgensGraph, Spark
- **Verdict:** PARTIALLY RELEVANT. Multi-model focus is broader than our needs. The JSON nested data portion is useful but queries span multiple data models (graph, relational, document), making adaptation complex.

### 8. NoBench (JSON Micro-Benchmark)

- **Data:** 16 million JSON documents (~600 bytes each) with unique strings, numbers, nested arrays of strings (Zipfian distribution), small nested objects, sparse attributes
- **Queries:** 10-12 simple operations covering common JSON patterns
- **Nesting depth:** 1-2 levels
- **Data availability:** Generator available
- **Verdict:** NOT SUITABLE. Shallow nesting (1-2 levels), micro-benchmark scale. Designed for NoSQL JSON stores, not columnar nested processing.

### 9. YCSB-JSON (Extended YCSB for JSON)

- **Source:** Couchbase blog / extended YCSB
- **Operations:** NestScan (1-level nested query), ArrayDeepScan (2-level nested array query)
- **Nesting depth:** 1-2 levels
- **Data availability:** Extended YCSB configurations
- **Verdict:** NOT SUITABLE. Shallow nesting, OLTP-oriented (single document operations), not analytical.

### 10. Rumble / JSONiq on Spark (VLDB 2020)

- **Source:** https://github.com/RumbleDB/rumble
- **Paper:** "Rumble: Data Independence for Large Messy Data Sets" by ETH Zurich
- **Data:** GitHub Archive dataset (7.6TB uncompressed)
- **Queries:** JSONiq queries for counting, key discovery, nested array operations
- **Nesting depth:** Arbitrary (recursive structures supported)
- **Data availability:** GitHub Archive (public)
- **Verdict:** PARTIALLY RELEVANT. JSONiq is a different query paradigm. The GitHub Archive data is interesting but would need SQL query adaptation. More relevant as a data source than a benchmark suite.

### 11. LDBC Social Network Benchmark (SNB)

- **Source:** https://github.com/ldbc/ldbc_snb_datagen
- **Data:** Social network data (persons, posts, comments, friendships)
- **Queries:** Business Intelligence workload with complex analytical queries
- **Nesting depth:** 3-4 levels when denormalized (person -> posts[] -> comments[] -> author)
- **Data availability:** Official data generator with configurable scale factors (SF1 to SF30000)
- **Verdict:** PROMISING as data source. Rich nesting when denormalized, well-established generator. However, the benchmark queries are designed for graph/relational models - would need adaptation for nested Parquet. The denormalization step (relational -> nested) needs to be done manually.

### 12. GitHub Archive

- **Source:** https://gharchive.org
- **Data:** GitHub event data (push events, pull requests, issues, etc.)
- **Schema:** event.payload.commits[].{author, message}, event.payload.pull_request.{user.login, base.repo.name}, event.payload.pages[].{action, title}
- **Queries:** None standard - used ad-hoc by BigQuery, ClickHouse, DuckDB demos
- **Nesting depth:** 2-3 levels
- **Data availability:** Free NDJSON, easily convertible to nested Parquet via DuckDB
- **Verdict:** EASY TO START. Real data with natural nesting. No standard queries but easy to write custom ones. Good for quick prototyping but lacks the rigor of an academic benchmark.

### 13. Columnar Storage Format Evaluation (VLDB 2024)

- **Paper:** "An Empirical Evaluation of Columnar Storage Formats" by Xinyu Zeng et al.
- **Focus:** Parquet vs ORC format comparison
- **Data:** TPC-DS query plan fragments with nested vectors
- **Key finding:** Parquet file size grows faster with schema tree depth; ORC spends more time transforming to Arrow
- **Verdict:** BACKGROUND REFERENCE. Useful for understanding format-level tradeoffs but not a usable benchmark for query-level evaluation.

### 14. Twitter / Social Media Datasets

- **Data:** Tweets with nested user objects, arrays of hashtags, arrays of mentions, arrays of URLs, nested quoted tweets
- **Schema:** tweet.entities.hashtags[].text, tweet.entities.user_mentions[].screen_name, tweet.user.{name, followers_count}
- **Queries:** Used in various papers (Mutable/Saarland, NoDB) but no standard query set
- **Nesting depth:** 2-3 levels
- **Data availability:** Archive Team Twitter Stream, academic datasets
- **Verdict:** PARTIALLY RELEVANT. Good nesting patterns but no standard queries. Twitter API changes have made new data harder to obtain.

### 15. Yelp Academic Dataset

- **Source:** https://www.yelp.com/dataset
- **Data:** Businesses with nested categories, attributes, hours; reviews referencing businesses and users
- **Nesting depth:** 2 levels (business -> reviews[] -> user)
- **Queries:** None standard
- **Data availability:** Free for academic use
- **Verdict:** SHALLOW NESTING. Only 2 levels, limited array-of-struct patterns. Better suited for document store benchmarks.

---

## Summary

### Suitable for our use case (flat-read vs unnest on nested Parquet)

| Rank | Benchmark | Why | Status |
|------|-----------|-----|--------|
| 1 | **Smith et al. TPC-H-N** (VLDB 2021) | Systematic nesting levels 0-4, narrow/wide query variants, directly tests projection pushdown | Need to find/reproduce queries |
| 2 | **RealNest** (CWI) | 28 real-world nested tables, diverse schemas | Need to write queries |
| 3 | **LDBC SNB** | Deep nesting when denormalized, official data generator | Need denormalization + query adaptation |
| 4 | **GitHub Archive** | Easy setup, real data, natural nesting | Need to write queries |
| 5 | **XMark** | 20 well-designed queries, data generator | Needs XML->Parquet + XQuery->SQL |

### Not suitable

| Benchmark | Reason |
|-----------|--------|
| JsonBENCH | Flat data, JSON parsing focus, no array nesting |
| Dremel | Proprietary data |
| NoBench | Shallow nesting, NoSQL micro-benchmark |
| YCSB-JSON | Shallow nesting, OLTP focus |
| Yelp | Only 2 levels, limited nesting |

### Background references (not directly usable as benchmarks)

| Reference | Value |
|-----------|-------|
| Dremel paper | Foundational nested columnar concepts |
| HEP ADL Benchmark | Query pattern inspiration (filter nested arrays, then aggregate) |
| Columnar Format Evaluation | Format-level tradeoff understanding |

---

## Next Steps

1. Investigate **Smith et al.** paper for specific query definitions and data generation methodology
2. Evaluate **RealNest** tables for schema diversity and write custom flat-read queries
3. Consider combining: RealNest data + Smith et al. query patterns + our existing TPC-H nested setup
