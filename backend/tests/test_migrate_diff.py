"""The migration runner's schema comparison, without a database."""

import copy

import pytest

from app.db.migrate import diff_snapshots, metadata_snapshot
from app.db.models import Base


def _table() -> dict:
    return {
        "columns": {"id": ("INTEGER", False), "name": ("VARCHAR(50)", True)},
        "primary_key": ("id",),
        "indexes": {"ix_t_name": (("name",), False, None)},
        "foreign_keys": [(("name",), "other", ("name",))],
    }


def test_snapshot_of_the_models_does_not_differ_from_itself():
    snapshot = metadata_snapshot(Base.metadata)

    assert set(snapshot) == set(Base.metadata.tables)
    assert diff_snapshots(snapshot, copy.deepcopy(snapshot)) == []


def test_missing_and_unexpected_tables_are_reported():
    assert diff_snapshots({"a": _table()}, {"b": _table()}) == [
        "missing table a",
        "unexpected table b",
    ]


@pytest.mark.parametrize(
    "change, expected",
    [
        (lambda t: t["columns"].pop("name"), "missing column t.name (VARCHAR(50) NULL)"),
        (
            lambda t: t["columns"].update(extra=("TEXT", False)),
            "unexpected column t.extra (TEXT NOT NULL)",
        ),
        (
            lambda t: t["columns"].update(name=("TEXT", True)),
            "column t.name is TEXT NULL, expected VARCHAR(50) NULL",
        ),
        (
            lambda t: t["columns"].update(name=("VARCHAR(50)", False)),
            "column t.name is VARCHAR(50) NOT NULL, expected VARCHAR(50) NULL",
        ),
        (
            lambda t: t.update(primary_key=("id", "name")),
            "primary key of t is ('id', 'name'), expected ('id',)",
        ),
        (lambda t: t["indexes"].clear(), "missing index ix_t_name on t (name)"),
        (
            lambda t: t["indexes"].update(ix_more=(("id",), True, None)),
            "unexpected index ix_more on t UNIQUE (id)",
        ),
        (
            lambda t: t["indexes"].update(ix_t_name=(("id",), False, None)),
            "index ix_t_name on t is (id), expected (name)",
        ),
        (
            lambda t: t["indexes"].update(ix_t_name=(("name",), True, None)),
            "index ix_t_name on t is UNIQUE (name), expected (name)",
        ),
        (
            lambda t: t["indexes"].update(ix_t_name=(("name",), False, "id > 0")),
            "index ix_t_name on t is (name) WHERE id > 0, expected (name)",
        ),
        (
            lambda t: t["foreign_keys"].clear(),
            "missing foreign key on t: (('name',), 'other', ('name',))",
        ),
        (
            lambda t: t["foreign_keys"].append((("id",), "other", ("id",))),
            "unexpected foreign key on t: (('id',), 'other', ('id',))",
        ),
    ],
    ids=[
        "missing-column",
        "extra-column",
        "type",
        "nullability",
        "primary-key",
        "missing-index",
        "extra-index",
        "index-columns",
        "index-uniqueness",
        "index-predicate",
        "missing-foreign-key",
        "extra-foreign-key",
    ],
)
def test_each_kind_of_difference_is_named(change, expected):
    actual = _table()
    change(actual)

    assert diff_snapshots({"t": _table()}, {"t": actual}) == [expected]
