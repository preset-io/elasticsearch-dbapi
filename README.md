# ElasticSearch DBAPI


[![Build Status](https://github.com/preset-io/elasticsearch-dbapi/workflows/Python/badge.svg)](https://github.com/preset-io/elasticsearch-dbapi/actions)
[![PyPI version](https://badge.fury.io/py/elasticsearch-dbapi.svg)](https://badge.fury.io/py/elasticsearch-dbapi)
[![Coverage Status](https://codecov.io/github/preset-io/elasticsearch-dbapi/coverage.svg?branch=master)](https://codecov.io/github/preset-io/elasticsearch-dbapi)


`elasticsearch-dbapi` Implements a DBAPI (PEP-249) and SQLAlchemy dialect,
that enables SQL access on elasticsearch clusters for query only access.

On Elastic Elasticsearch:
Uses Elastic X-Pack [SQL API](https://www.elastic.co/guide/en/elasticsearch/reference/current/xpack-sql.html)

On OpenSearch (AWS ES):
[OpenSearch SQL](https://opensearch.org/docs/latest/search-plugins/sql/sql/index/)

This library supports Elasticsearch 7.x, Elasticsearch 8.x (via compatibility mode), and OpenSearch 2.x.

**Note:** To connect to Elasticsearch 8.x, set the environment variable `ELASTIC_CLIENT_APIVERSIONING=1` on your **Python application** (not on Elasticsearch itself). This enables the elasticsearch-py client compatibility mode.

### Installation

```bash
$ pip install elasticsearch-dbapi
```

To install support for AWS Elasticsearch Service / [Open Distro](https://opendistro.github.io/for-elasticsearch/features/SQL%20Support.html):

```bash
$ pip install elasticsearch-dbapi[opendistro]
```

### Usage:

#### Using DBAPI:

```python
from es.elastic.api import connect

conn = connect(host='localhost')
curs = conn.cursor()
curs.execute(
    "select * from flights LIMIT 10"
)
print([row for row in curs])
```

#### Using SQLAlchemy execute:

```python
from sqlalchemy.engine import create_engine

engine = create_engine("elasticsearch+http://localhost:9200/")
rows = engine.connect().execute(
    "select * from flights LIMIT 10"
)
print([row for row in rows])
```

#### Using SQLAlchemy:

```python
from sqlalchemy import func, select
from sqlalchemy.engine import create_engine
from sqlalchemy.schema import MetaData, Table


engine = create_engine("elasticsearch+http://localhost:9200/")
logs = Table("flights", MetaData(bind=engine), autoload=True)
count = select([func.count("*")], from_obj=logs).scalar()
print(f"COUNT: {count}")
```

#### Using SQLAlchemy reflection:

```python

from sqlalchemy.engine import create_engine
from sqlalchemy.schema import Table, MetaData

engine = create_engine("elasticsearch+http://localhost:9200/")
logs = Table("flights", MetaData(bind=engine), autoload=True)
print(engine.table_names())

metadata = MetaData()
metadata.reflect(bind=engine)
print([table for table in metadata.sorted_tables])
print(logs.columns)
```

#### Connection Parameters:

[elasticsearch-py](https://elasticsearch-py.readthedocs.io/en/master/index.html)
is used to establish connections and transport, this is the official
elastic python library. `Elasticsearch` constructor accepts multiple optional parameters
that can be used to properly configure your connection on aspects like security, performance
and high availability. These optional parameters can be set at the connection string, for
example:

 ```bash
    elasticsearch+http://localhost:9200/?http_compress=True&timeout=100
```
will set transport to use gzip (http_compress) and timeout to 10 seconds.

For more information on configuration options, look at `elasticsearch-py`’s documentation:
- [Transport Options](https://elasticsearch-py.readthedocs.io/en/master/connection.html#transport)
- [HTTP tranport](https://elasticsearch-py.readthedocs.io/en/master/transports.html#urllib3httpconnection)

The connection string follows RFC-1738, to support multiple nodes you should use `sniff_*` parameters

#### Fetch size

By default the maximum number of rows which get fetched by a single query
is limited to 10000. This can be adapted through the `fetch_size`
parameter:

```python
from es.elastic.api import connect

conn = connect(host="localhost", fetch_size=1000)
curs = conn.cursor()
```

If more than 10000 rows should get fetched then
[max_result_window](https://www.elastic.co/guide/en/elasticsearch/reference/7.x/index-modules.html#dynamic-index-settings)
has to be adapted as well.

#### Time zone

By default, elasticsearch query time zone defaults to `Z` (UTC). This can be adapted through the `time_zone`
parameter:

```python
from es.elastic.api import connect

conn = connect(host="localhost", time_zone="Asia/Shanghai")
curs = conn.cursor()
```

Temporal result columns are converted to Python `datetime`, `date`, or `time`
objects when every value can be represented without loss. Timezone-aware
`datetime` results are normalized to UTC, including when `time_zone` crosses a
DST transition; decoded OpenSearch timestamps are consistently naive UTC,
including legacy raw `_source` values with `Z` or explicit offsets. Columns containing
unrepresentable precision (such as nonzero nanoseconds) retain their original
strings and offsets instead.

### Tests

To run tests, launch Elasticsearch and/or OpenSearch using docker-compose:

```bash
$ docker-compose up -d
$ pytest -v es/tests
```

The docker-compose file includes:
- Elasticsearch 7.x on port 9200
- Elasticsearch 8.x on port 9201
- OpenSearch 2.x on port 19200

To run tests against Elasticsearch 8.x:
```bash
$ export ELASTIC_CLIENT_APIVERSIONING=1  # Set on your Python environment
$ export ES_PORT=9201
$ pytest -v es/tests
```

To run tests against OpenSearch:
```bash
$ export ES_DRIVER=odelasticsearch
$ export ES_PORT=19200
$ pytest -v es/tests
```

### Special case for sql opendistro endpoint (AWS ES)

AWS ES exposes the opendistro SQL plugin, and it follows a different SQL dialect.
Using the `odelasticsearch` driver:

```python
from sqlalchemy.engine import create_engine

engine = create_engine(
    "odelasticsearch+https://search-SOME-CLUSTER.us-west-2.es.amazonaws.com:443/"
)
rows = engine.connect().execute(
    "select count(*), Carrier from flights GROUP BY Carrier"
)
print([row for row in rows])
```

Or using DBAPI:
```python
from es.opendistro.api import connect

conn = connect(host='localhost',port=9200,path="", scheme="http")

curs = conn.cursor().execute(
    "select * from flights LIMIT 10"
)

print([row for row in curs])
```

### Opendistro (AWS ES) Basic authentication

Basic authentication is configured as expected on the <username>,<password> fields of the URI

```python
from sqlalchemy.engine import create_engine

engine = create_engine(
    "odelasticsearch+https://my_user:my_password@search-SOME-CLUSTER.us-west-2.es.amazonaws.com:443/"
)
```

IAM AWS Authentication keys are passed on the URI basic auth location, and by setting `aws_keys`

Query string keys are:

- aws_keys
- aws_region

```python
from sqlalchemy.engine import create_engine

engine = create_engine(
    "odelasticsearch+https://<AWS_ACCESS_KEY>:<AWS_SECRET_KEY>@search-SOME-CLUSTER.us-west-2.es.amazonaws.com:443/?aws_keys=1&&aws_region=<AWS_REGION>"
)
```

IAM AWS profile is configured has a query parameter name `aws_profile` on the URI. The value for the key provides the AWS region

```python
from sqlalchemy.engine import create_engine

engine = create_engine(
    "odelasticsearch+https://search-SOME-CLUSTER.us-west-2.es.amazonaws.com:443/?aws_profile=us-west-2"
)
```

Using the new SQL engine:

Opendistro 1.13.0 brings (enabled by default) a new SQL engine, with lots of improvements and fixes.
Take a look at the [release notes](https://github.com/opendistro-for-elasticsearch/sql/blob/develop/docs/dev/NewSQLEngine.md)

This DBAPI has to behave slightly different for SQL v1 and SQL v2, by default we comply with v1,
to enable v2 support, pass `v2=true` has a query parameter.

```
odelasticsearch+https://search-SOME-CLUSTER.us-west-2.es.amazonaws.com:443/?aws_profile=us-west-2&v2=true
```

To connect to the provided Opendistro ES on `docker-compose` use the following URI:
`odelasticsearch+https://admin:admin@localhost:9400/?verify_certs=False`

### Known limitations

This library does not yet support the following features:

- Array type columns are not supported. Elaticsearch SQL does not support them either.
SQLAlchemy `get_columns` will exclude them.
- `object` and `nested` column types are not well supported and are converted to strings
- Indexes that whose name start with `.`
- GEO points are not currently well-supported and are converted to strings

- AWS ES (opendistro elascticsearch) is supported (still beta), known limitations are:
  * You are only able to `GROUP BY` keyword fields (new [experimental](https://github.com/opendistro-for-elasticsearch/sql#experimental)
 opendistro SQL already supports it)
  * Indices with dots are not supported (indices like 'audit_log.2021.01.20'),
  on these cases we recommend the use of aliases

- Open Distro 1.13 with `v2` off (the default for `odelasticsearch`): the driver
  sends `fetch_size`, which selects the SQL plugin's legacy engine. Its grammar
  rejects some standard SQL with `SyntaxAnalysisException`, for example
  `SELECT NULL AS n` ("offending symbol [<EOF>]") and
  `SELECT CAST(timestamp AS DATE), CAST(timestamp AS TIME) FROM t`
  ("offending symbol [DATE]"). This is the server's grammar; the driver
  retries such a statement once without `fetch_size`, which the v2 engine
  answers, so it costs one extra request. Those v2 answers cannot use the SQL
  cursor, so more than 10000 rows raise `DataError`. A statement both engines
  reject raises the legacy engine's error. The legacy engine also reports
  `date` fields as `date` with full timestamp values; they are returned as
  naive UTC `datetime.datetime` objects, including raw ISO values with `Z`
  or offsets. Date-only mapped fields rendered as full midnight timestamps
  become `datetime.datetime` too; SQL `DATE` results remain `datetime.date`.
- OpenSearch users without cluster privileges cannot read the server version
  (`cluster:monitor/main`) or `plugins.query.size_limit`
  (`cluster:monitor/state`), the most rows the SQL plugin returns without
  paging. For them an unpaged plain SELECT is asked for again with an explicit
  LIMIT (one extra SQL request per statement). For an unpaged aggregation
  (e.g. `GROUP BY` with `v2=true`), `SELECT 1 FROM <table>` measures the capped
  row count and an uncapped `SELECT COUNT(*) FROM <table>` measures the table
  size. A result below the probe count is complete; when the probe fetched
  every document, up to that many groups are accepted. Other ambiguous
  answers raise `DataError` rather than return possibly incomplete groups.
  Virtual datasets use the LIMIT-wrapped subquery as the probe source, not
  its underlying physical table. Inner aggregations (GROUP BY, DISTINCT or
  aggregate functions) are checked individually, innermost first, including
  subqueries with their own LIMIT and those in predicates. An outer COUNT,
  LIMIT or matching probe/count pair cannot prove a capped inner listing
  complete. This adds one request per inner aggregation, plus any probes
  needed to validate it; ambiguous inner groups raise `DataError`. An outer
  ungrouped aggregate returns one row only after its inputs pass these checks.
  A top-level HAVING validates the unfiltered group listing before
  accepting the filtered answer, even without ORDER BY or LIMIT.
  This document-count bound assumes single-valued group keys: multi-valued
  keys can hide truncation when the size limit equals the document count.

  **Request cost is per connection.** Version and settings discovery each
  can incur one forbidden request (`GET /` and `GET /_cluster/settings`),
  cached even on failure. The first aggregation needing completeness probes
  over each table adds two SQL requests; `SELECT 1` transfers up to the
  configured size limit (10000 rows on recent defaults), while `COUNT(*)`
  returns one row. Metadata and table probes are cached only on that
  connection. Failed or empty table probes are retried on later statements;
  failed probes are included in ambiguous-result errors. Positive cached
  table bounds assume the table has not grown on that connection, for both
  aggregations and plain SELECTs. Subquery
  probes are not cached and add two requests per statement when needed, on
  top of subquery preparation. Superset's NullPool opens a fresh connection for each query,
  so these costs recur for each chart: an unpaged plain SELECT can cost four
  requests including discovery and its explicit-LIMIT retry, and a grouped
  query five including discovery and both probes. A failed legacy-engine
  request or paging-permission retry adds another request. Granting the
  cluster privileges above avoids the completeness probes.
