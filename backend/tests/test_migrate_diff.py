"""The migration runner's schema comparison, without a database."""

import copy

import pytest

from app.db.migrate import AUTOINCREMENT, diff_snapshots, metadata_snapshot
from app.db.models import Base


NO_ACTION = "ON DELETE NO ACTION ON UPDATE NO ACTION MATCH SIMPLE NOT DEFERRABLE"
CASCADE = "ON DELETE CASCADE ON UPDATE NO ACTION MATCH SIMPLE NOT DEFERRABLE"


def _column(type_: str, nullable: bool, default: str | None = None) -> dict:
    return {"type": type_, "nullable": nullable, "default": default}


def _index(*columns: str, **changes) -> dict:
    return {
        "columns": columns,
        "unique": False,
        "method": "btree",
        "plain": True,
        "valid": True,
        "predicate": None,
        **changes,
    }


def _table() -> dict:
    return {
        "columns": {
            "id": _column("INTEGER", False, AUTOINCREMENT),
            "name": _column("VARCHAR(50)", True),
        },
        "primary_key": ("id",),
        "indexes": {"ix_t_name": _index("name")},
        "foreign_keys": [(("name",), "other", ("name",), NO_ACTION)],
        "extras": [],
    }


def _set_column(name: str, *shape):
    return lambda t: t["columns"].update({name: _column(*shape)})


def _set_index(**changes):
    return lambda t: t["indexes"]["ix_t_name"].update(changes)


def test_snapshot_of_the_models_does_not_differ_from_itself():
    snapshot = metadata_snapshot(Base.metadata)

    assert set(snapshot) == set(Base.metadata.tables)
    assert diff_snapshots(snapshot, copy.deepcopy(snapshot)) == []


def test_missing_and_unexpected_tables_are_reported():
    assert diff_snapshots({"a": _table()}, {"b": _table()}) == [
        "missing table a",
        "unexpected table b",
    ]


FK = "(name) REFERENCES other(name)"
AUTO = "INTEGER NOT NULL, auto-increment (owned sequence or identity)"
IRREGULAR = "with expressions or non-default ordering, operator class or collation"

# id: (change to the actual table, the lines it must produce)
CHANGES = {
    "missing-column": (
        lambda t: t["columns"].pop("name"),
        ["missing column t.name (VARCHAR(50) NULL)"],
    ),
    "extra-column": (
        _set_column("extra", "TEXT", False),
        ["unexpected column t.extra (TEXT NOT NULL)"],
    ),
    "type": (
        _set_column("name", "TEXT", True),
        ["column t.name is TEXT NULL, expected VARCHAR(50) NULL"],
    ),
    "nullability": (
        _set_column("name", "VARCHAR(50)", False),
        ["column t.name is VARCHAR(50) NOT NULL, expected VARCHAR(50) NULL"],
    ),
    "default-lost": (
        _set_column("id", "INTEGER", False),
        [f"column t.id is INTEGER NOT NULL, expected {AUTO}"],
    ),
    "default-added": (
        _set_column("name", "VARCHAR(50)", True, "'x'"),
        ["column t.name is VARCHAR(50) NULL DEFAULT 'x', expected VARCHAR(50) NULL"],
    ),
    "primary-key": (
        lambda t: t.update(primary_key=("id", "name")),
        ["primary key of t is ('id', 'name'), expected ('id',)"],
    ),
    "missing-index": (
        lambda t: t["indexes"].clear(),
        ["missing index ix_t_name on t USING btree (name)"],
    ),
    "extra-index": (
        lambda t: t["indexes"].update(ix_more=_index("id", unique=True)),
        ["unexpected index ix_more on t UNIQUE USING btree (id)"],
    ),
    "index-columns": (
        _set_index(columns=("id",)),
        ["index ix_t_name on t is USING btree (id), expected USING btree (name)"],
    ),
    "index-uniqueness": (
        _set_index(unique=True),
        ["index ix_t_name on t is UNIQUE USING btree (name), expected USING btree (name)"],
    ),
    "index-method": (
        _set_index(method="hash"),
        ["index ix_t_name on t is USING hash (name), expected USING btree (name)"],
    ),
    "index-not-plain": (
        _set_index(plain=False),
        [f"index ix_t_name on t is USING btree (name) {IRREGULAR}, expected USING btree (name)"],
    ),
    "index-invalid": (
        _set_index(valid=False),
        ["index ix_t_name on t is USING btree (name) (INVALID), expected USING btree (name)"],
    ),
    "index-predicate": (
        _set_index(predicate="id > 0"),
        ["index ix_t_name on t is USING btree (name) WHERE id > 0, expected USING btree (name)"],
    ),
    "missing-foreign-key": (
        lambda t: t["foreign_keys"].clear(),
        [f"missing foreign key on t: {FK} {NO_ACTION}"],
    ),
    "extra-foreign-key": (
        lambda t: t["foreign_keys"].append((("id",), "other", ("id",), NO_ACTION)),
        [f"unexpected foreign key on t: (id) REFERENCES other(id) {NO_ACTION}"],
    ),
    "foreign-key-options": (
        lambda t: t.update(foreign_keys=[(("name",), "other", ("name",), CASCADE)]),
        [
            f"missing foreign key on t: {FK} {NO_ACTION}",
            f"unexpected foreign key on t: {FK} {CASCADE}",
        ],
    ),
    "extra-object": (
        lambda t: t["extras"].append("row-level security enabled"),
        ["unexpected row-level security enabled on t"],
    ),
}


@pytest.mark.parametrize("change, expected", CHANGES.values(), ids=CHANGES.keys())
def test_each_kind_of_difference_is_named(change, expected):
    actual = _table()
    change(actual)

    assert diff_snapshots({"t": _table()}, {"t": actual}) == expected
