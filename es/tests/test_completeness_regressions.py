"""Offline completeness regressions using the SQL transport fakes."""

from es import exceptions
from es.opendistro import api as opendistro_api
from es.tests.test_offline_contract import (
    FakeCluster,
    FakeOpenSearchSQL,
    LEGACY_PAGING_FAILURE_HTTP_200,
    sql_answer,
)
import pytest


class GroupedSubquerySQL(FakeOpenSearchSQL):
    """Model outer operations over an already capped inner group listing."""

    def __call__(self, method, path, payload):
        if payload and "query" in payload:
            query = payload["query"]
            if "GROUP BY" in query or "SELECT DISTINCT" in query:
                groups = min(self.docs, self.size_limit)
                if query.startswith("SELECT COUNT(*)") and "FROM (" in query:
                    return sql_answer([groups])
                return sql_answer(range(1, groups + 1))
        return super().__call__(method, path, payload)


class TestReviewCompletenessRegressions:
    @pytest.mark.parametrize("v2", [False, True])
    @pytest.mark.parametrize("inner_limit", ["", " LIMIT 10000"])
    def test_virtual_dataset_plain_select_is_complete(self, v2, inner_limit):
        cursor = opendistro_api.connect(v2=v2).cursor()
        fake = FakeOpenSearchSQL(privileged=False, docs=5)
        query = f"SELECT w FROM (SELECT w FROM pages{inner_limit}) AS virtual_table"
        with FakeCluster(cursor, fake, server_version=None) as cluster:
            assert cursor.execute(query).fetchall() == [(i,) for i in range(1, 6)]
        probes = [request[2]["query"] for request in cluster.sql_requests()[-2:]]
        inner = "SELECT w FROM pages" + (inner_limit or "\nLIMIT 10000\n")
        assert probes == [
            f"SELECT {projection} FROM ({inner}) AS es_size_limit_source"
            for projection in ("1", "COUNT(*)")
        ]

    @pytest.mark.parametrize("v2", [False, True])
    @pytest.mark.parametrize("inner_limit", ["", " LIMIT 10000"])
    def test_virtual_dataset_capped_plain_select_is_rejected(self, v2, inner_limit):
        cursor = opendistro_api.connect(v2=v2).cursor()
        fake = FakeOpenSearchSQL(privileged=False, docs=25)
        query = f"SELECT w FROM (SELECT w FROM pages{inner_limit}) AS virtual_table"
        with FakeCluster(cursor, fake, server_version=None):
            with pytest.raises(exceptions.DataError, match="10 rows"):
                cursor.execute(query)

    @pytest.mark.parametrize("v2", [False, True])
    def test_virtual_dataset_plain_select_needs_successful_count(self, v2):
        cursor = opendistro_api.connect(v2=v2).cursor()
        fake = FakeOpenSearchSQL(privileged=False, docs=5)

        def handler(method, path, payload):
            if payload and "AS es_size_limit_source" in payload["query"]:
                if payload["query"].startswith("SELECT COUNT(*)"):
                    return FakeOpenSearchSQL.denied
            return fake(method, path, payload)

        with FakeCluster(cursor, handler, server_version=None):
            with pytest.raises(exceptions.DataError, match="5 rows"):
                cursor.execute("SELECT w FROM (SELECT w FROM pages) AS virtual_table")

    @pytest.mark.parametrize("v2", [False, True])
    def test_join_cannot_use_complete_first_source_as_row_bound(self, v2):
        cursor = opendistro_api.connect(v2=v2).cursor()
        fake = FakeOpenSearchSQL(privileged=False, docs=5)

        def handler(method, path, payload):
            if payload and "JOIN" in payload["query"]:
                if "fetch_size" in payload:
                    return LEGACY_PAGING_FAILURE_HTTP_200
                # A join may have more rows than its complete first source.
                return sql_answer(range(5))
            return fake(method, path, payload)

        with FakeCluster(cursor, handler, server_version=None):
            with pytest.raises(exceptions.DataError, match="5 rows"):
                cursor.execute("SELECT p.w FROM pages p CROSS JOIN pages q")

    @pytest.mark.parametrize("v2", [False, True])
    @pytest.mark.parametrize("suffix", ["", " LIMIT 10000"])
    def test_virtual_dataset_group_count_is_complete(self, v2, suffix):
        cursor = opendistro_api.connect(v2=v2).cursor()
        fake = FakeOpenSearchSQL(privileged=False, docs=5)
        query = (
            "SELECT w, COUNT(*) AS c FROM (SELECT w FROM pages) "
            "AS virtual_table GROUP BY w" + suffix
        )
        with FakeCluster(cursor, fake, server_version=None):
            assert len(cursor.execute(query).fetchall()) == 5

    @pytest.mark.parametrize("v2", [False, True])
    def test_virtual_dataset_outer_count_is_one_row(self, v2):
        cursor = opendistro_api.connect(v2=v2).cursor()
        fake = FakeOpenSearchSQL(privileged=False, docs=5)
        query = (
            "SELECT COUNT(*) AS count FROM (SELECT w FROM pages) "
            "AS virtual_table LIMIT 10000"
        )
        with FakeCluster(cursor, fake, server_version=None):
            assert cursor.execute(query).fetchall() == [(5,)]

    @pytest.mark.parametrize("table", [".ds-logs-000001", ".kibana", "logs+archive"])
    def test_hidden_and_plus_index_probe(self, table):
        from es.opendistro.sqltext import first_table

        query = f"SELECT w, COUNT(*) FROM {table} GROUP BY w"
        assert first_table(query) == table
        assert first_table('SELECT w FROM default."pages"') == 'default."pages"'
        cursor = opendistro_api.connect(v2=True).cursor()
        with FakeCluster(
            cursor, FakeOpenSearchSQL(privileged=False, docs=5), server_version=None
        ) as cluster:
            assert len(cursor.execute(query).fetchall()) == 5
        assert cluster.sql_requests()[-2][2]["query"] == f"SELECT 1 FROM {table}"

    @pytest.mark.parametrize("quote", ['"', "`"])
    @pytest.mark.parametrize("alias", ["FROM tiny", "open("])
    def test_quoted_aliases_do_not_change_completeness(self, quote, alias):
        from es.opendistro.sqltext import first_table, is_ungrouped

        query = (
            f"SELECT w AS {quote}{alias}{quote}, COUNT(*) AS c " "FROM pages GROUP BY w"
        )
        assert first_table(query) == "pages"
        assert not is_ungrouped(query)
        cursor = opendistro_api.connect(v2=True).cursor()
        fake = FakeOpenSearchSQL(privileged=False, docs=25)

        def handler(method, path, payload):
            if (
                payload
                and "FROM tiny" in payload["query"]
                and "GROUP BY" not in payload["query"]
            ):
                return sql_answer(range(25))
            return fake(method, path, payload)

        with FakeCluster(cursor, handler, server_version=None):
            with pytest.raises(exceptions.DataError):
                cursor.execute(query)

    @pytest.mark.parametrize("v2", [False, True])
    @pytest.mark.parametrize("privileged", [False, True])
    @pytest.mark.parametrize("threshold", [8, 10])
    @pytest.mark.parametrize(
        "suffix",
        ["", " ORDER BY c DESC", " LIMIT 10000", " ORDER BY c DESC LIMIT 10000"],
    )
    def test_having_checks_unfiltered_groups(self, v2, privileged, threshold, suffix):
        cursor = opendistro_api.connect(v2=v2).cursor()
        fake = FakeOpenSearchSQL(privileged=privileged)
        groups = [(f"w{i:02d}", i) for i in range(1, 26)]
        truth = [row for row in groups if row[1] > threshold]

        def handler(method, path, payload):
            if payload and "GROUP BY" in payload["query"]:
                if "fetch_size" in payload:
                    return LEGACY_PAGING_FAILURE_HTTP_200
                rows = groups[:10]
                if "HAVING" in payload["query"]:
                    rows = [row for row in rows if row[1] > threshold]
                if "ORDER BY" in payload["query"]:
                    rows = sorted(rows, key=lambda row: row[1], reverse=True)
                return 200, {
                    "schema": [
                        {"name": "w", "type": "text"},
                        {"name": "c", "type": "integer"},
                    ],
                    "datarows": rows,
                    "status": 200,
                }
            if payload and payload["query"] == "SELECT COUNT(*) FROM pages":
                return sql_answer([sum(range(1, 26))])
            return fake(method, path, payload)

        query = (
            "SELECT w, COUNT(*) AS c FROM pages GROUP BY w "
            f"HAVING COUNT(*) > {threshold}" + suffix
        )
        with FakeCluster(cursor, handler, server_version=None):
            try:
                rows = cursor.execute(query).fetchall()
            except exceptions.DataError:
                pass
            else:
                assert sorted(rows) == sorted(truth)

    @pytest.mark.parametrize("failure", ["error", "empty", "count_error"])
    def test_transient_probe_is_retried_on_same_connection(self, failure):
        conn = opendistro_api.connect(v2=True)
        fake = FakeOpenSearchSQL(privileged=False, docs=5)
        attempts = 0

        def handler(method, path, payload):
            nonlocal attempts
            target = (
                "SELECT COUNT(*) FROM pages"
                if failure == "count_error"
                else "SELECT 1 FROM pages"
            )
            if payload and payload["query"] == target:
                attempts += 1
                if attempts == 1:
                    if failure == "empty":
                        return sql_answer([])
                    return 400, {
                        "error": {
                            "type": "ProbeUnavailable",
                            "reason": "probe temporarily unavailable",
                        },
                        "status": 400,
                    }
            return fake(method, path, payload)

        query = "SELECT w, COUNT(*) AS c FROM pages GROUP BY w"
        with FakeCluster(conn.cursor(), handler, server_version=None):
            with pytest.raises(exceptions.DataError) as error:
                conn.cursor().execute(query)
            if failure != "empty":
                assert "probe temporarily unavailable" in str(error.value)
            assert len(conn.cursor().execute(query).fetchall()) == 5
        assert attempts == 2

    @pytest.mark.parametrize("v2", [False, True])
    @pytest.mark.parametrize("inner_limit", ["", " LIMIT 10000"])
    def test_virtual_dataset_capped_groups_are_rejected(self, v2, inner_limit):
        cursor = opendistro_api.connect(v2=v2).cursor()
        fake = FakeOpenSearchSQL(privileged=False, docs=25)
        query = (
            f"SELECT w, COUNT(*) FROM (SELECT w FROM pages{inner_limit}) "
            "AS virtual_table GROUP BY w"
        )
        with FakeCluster(cursor, fake, server_version=None):
            with pytest.raises(exceptions.DataError, match="10 groups"):
                cursor.execute(query)

    @pytest.mark.parametrize("v2", [False, True])
    @pytest.mark.parametrize("inner_limit", ["", " LIMIT 10000"])
    @pytest.mark.parametrize(
        "inner", ["SELECT w FROM pages GROUP BY w", "SELECT DISTINCT w FROM pages"]
    )
    @pytest.mark.parametrize("nested", [False, True])
    @pytest.mark.parametrize(
        "outer",
        [
            "SELECT COUNT(*) AS count FROM ({inner}) AS virtual_table LIMIT 10000",
            "SELECT w FROM ({inner}) AS virtual_table LIMIT 10000",
            "SELECT w FROM ({inner}) AS virtual_table",
            "SELECT w, COUNT(*) FROM ({inner}) AS virtual_table GROUP BY w LIMIT 10000",
            "SELECT w FROM pages WHERE w IN ({inner}) LIMIT 10000",
        ],
    )
    def test_virtual_dataset_capped_inner_groups_are_rejected(
        self, v2, inner_limit, inner, nested, outer
    ):
        cursor = opendistro_api.connect(v2=v2).cursor()
        fake = GroupedSubquerySQL(privileged=False, docs=25)
        inner += inner_limit
        if nested:
            inner = f"SELECT w FROM ({inner}) AS nested_table"
        with FakeCluster(cursor, fake, server_version=None):
            with pytest.raises(exceptions.DataError, match="10 groups"):
                cursor.execute(outer.format(inner=inner))

    @pytest.mark.parametrize("v2", [False, True])
    @pytest.mark.parametrize("inner_limit", ["", " LIMIT 10000"])
    @pytest.mark.parametrize(
        "inner", ["SELECT w FROM pages GROUP BY w", "SELECT DISTINCT w FROM pages"]
    )
    @pytest.mark.parametrize("count", [False, True])
    def test_virtual_dataset_complete_inner_groups_are_accepted(
        self, v2, inner_limit, inner, count
    ):
        cursor = opendistro_api.connect(v2=v2).cursor()
        fake = GroupedSubquerySQL(privileged=False, docs=5)
        projection = "COUNT(*) AS count" if count else "w"
        query = (
            f"SELECT {projection} FROM ({inner}{inner_limit}) "
            "AS virtual_table LIMIT 10000"
        )
        with FakeCluster(cursor, fake, server_version=None):
            assert cursor.execute(query).fetchall() == (
                [(5,)] if count else [(i,) for i in range(1, 6)]
            )

    @pytest.mark.parametrize("v2", [False, True])
    @pytest.mark.parametrize("inner_limit", ["", " LIMIT 10000"])
    @pytest.mark.parametrize("projection", ["COUNT(*)", "w"])
    def test_virtual_dataset_empty_inner_having_is_not_proof(
        self, v2, inner_limit, projection
    ):
        cursor = opendistro_api.connect(v2=v2).cursor()
        fake = GroupedSubquerySQL(privileged=False, docs=25)

        def handler(method, path, payload):
            if payload and "HAVING" in payload["query"]:
                if payload["query"].startswith("SELECT COUNT(*)"):
                    return sql_answer([0])
                return sql_answer([])
            return fake(method, path, payload)

        query = (
            f"SELECT {projection} FROM (SELECT w FROM pages GROUP BY w "
            f"HAVING COUNT(*) > 10{inner_limit}) AS virtual_table LIMIT 10000"
        )
        with FakeCluster(cursor, handler, server_version=None):
            with pytest.raises(exceptions.DataError, match="10 groups"):
                cursor.execute(query)

    @pytest.mark.parametrize("v2", [False, True])
    @pytest.mark.parametrize(
        "source", ["pages AS a", "(SELECT w FROM pages LIMIT 10) AS a"]
    )
    def test_comma_join_cannot_use_first_source_as_row_bound(self, v2, source):
        cursor = opendistro_api.connect(v2=v2).cursor()
        fake = FakeOpenSearchSQL(privileged=False, docs=10)

        def handler(method, path, payload):
            if payload and ", pages b" in payload["query"]:
                if "fetch_size" in payload:
                    return LEGACY_PAGING_FAILURE_HTTP_200
                # The full cross product has 100 rows, not the capped ten.
                return sql_answer(range(10))
            return fake(method, path, payload)

        with FakeCluster(cursor, handler, server_version=None):
            with pytest.raises(exceptions.DataError, match="10 rows"):
                cursor.execute(f"SELECT a.w FROM {source}, pages b")

    @pytest.mark.parametrize("v2", [False, True])
    @pytest.mark.parametrize("join", [", pages b", " CROSS JOIN pages b"])
    def test_join_over_grouped_source_cannot_use_source_bound(self, v2, join):
        cursor = opendistro_api.connect(v2=v2).cursor()
        fake = GroupedSubquerySQL(privileged=False, docs=5)
        query = (
            "SELECT a.w FROM (SELECT w FROM pages GROUP BY w LIMIT 10000) AS a" + join
        )
        with FakeCluster(cursor, fake, server_version=None):
            with pytest.raises(exceptions.DataError, match="5 groups"):
                cursor.execute(query)

    @pytest.mark.parametrize(
        "query, expected",
        [
            ("SELECT w, n FROM pages ORDER BY w, n", False),
            ('SELECT "a,b" FROM "pages,archive"', False),
            ("SELECT w FROM pages WHERE w IN (1, 2)", False),
            ("SELECT w FROM pages a, pages b WHERE a.w = b.w", True),
            ("SELECT w FROM (SELECT w, n FROM pages) a, pages b", True),
        ],
    )
    def test_comma_join_detection_respects_clause_and_quote_boundaries(
        self, query, expected
    ):
        from es.opendistro.sqltext import has_comma_join

        assert has_comma_join(query) is expected
        if expected:
            assert not opendistro_api.is_pageable(query)

    def test_comma_join_group_order_requires_unfiltered_probe(self):
        from es.opendistro.sqltext import grouped_order_probe

        listing = "SELECT a.w FROM pages a, pages b GROUP BY a.w"
        assert grouped_order_probe(listing + " ORDER BY a.w LIMIT 5") == listing

    def test_subquery_validation_order_ignores_quoted_sql(self):
        from es.opendistro.sqltext import subqueries

        inner = 'SELECT w AS "(SELECT ignored)" FROM pages GROUP BY w LIMIT 10000'
        outer = f"SELECT w FROM ({inner}) AS nested_table LIMIT 10000"
        assert subqueries(f"SELECT COUNT(*) FROM ({outer}) AS virtual_table") == [
            inner,
            outer,
        ]

    def test_outer_grouping_ignores_inner_clauses_and_quoted_keywords(self):
        from es.opendistro.sqltext import grouped_order_probe, is_ungrouped

        assert is_ungrouped(
            'SELECT COUNT(*) AS "GROUP BY (" FROM '
            "(SELECT DISTINCT w FROM pages GROUP BY w) AS virtual_table"
        )
        assert not is_ungrouped(
            "SELECT DISTINCT w FROM (SELECT w FROM pages) AS virtual_table"
        )
        assert (
            grouped_order_probe(
                'SELECT w AS "HAVING (", COUNT(*) FROM pages GROUP BY w'
            )
            is None
        )
        assert (
            grouped_order_probe(
                "SELECT w FROM (SELECT w FROM pages GROUP BY w HAVING COUNT(*) > 8) "
                "AS virtual_table GROUP BY w"
            )
            is None
        )
