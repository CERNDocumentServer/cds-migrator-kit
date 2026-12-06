# -*- coding: utf-8 -*-
#
# Copyright (C) 2026 CERN.
#
# CDS-RDM is free software; you can redistribute it and/or modify it under
# the terms of the MIT License; see LICENSE file for more details.

"""Tests of the stats aggregate command: bounded, month by month, bookmark-safe."""

from datetime import datetime

from click.testing import CliRunner

from cds_migrator_kit.rdm.cli import _month_chunks, aggregate
from cds_migrator_kit.rdm.stats import event_generator
from cds_migrator_kit.videos.weblecture_migration.stats import (
    event_generator as videos_event_generator,
)


def _chunks(start, end):
    return list(
        _month_chunks(
            datetime.strptime(start, "%Y-%m-%d"), datetime.strptime(end, "%Y-%m-%d")
        )
    )


def test_month_chunks_start_in_the_middle_of_a_month():
    assert _chunks("2017-01-15", "2017-03-10") == [
        ("2017-01-15", "2017-01-31"),
        ("2017-02-01", "2017-02-28"),
        ("2017-03-01", "2017-03-10"),
    ]


def test_month_chunks_single_day():
    assert _chunks("2017-05-05", "2017-05-05") == [("2017-05-05", "2017-05-05")]


def test_month_chunks_year_rollover_and_leap_year():
    assert _chunks("2023-12-20", "2024-02-29") == [
        ("2023-12-20", "2023-12-31"),
        ("2024-01-01", "2024-01-31"),
        ("2024-02-01", "2024-02-29"),
    ]


def test_aggregate_never_moves_the_bookmarks(test_app, mocker):
    """Every call is bounded and keeps the live bookmarks untouched."""
    aggr = mocker.patch("invenio_stats.tasks.aggregate_events")
    reindex = mocker.patch("invenio_rdm_records.services.tasks.reindex_stats")
    bookmark = mocker.patch("invenio_stats.bookmark.BookmarkAPI.set_bookmark")

    result = CliRunner().invoke(
        aggregate, ["--start-date", "2017-01-15", "--end-date", "2017-02-10"]
    )

    assert result.exit_code == 0, result.output
    assert aggr.call_count == 2
    for call in aggr.call_args_list:
        assert call.args[0] == ["record-view-agg", "file-download-agg"]
        assert call.kwargs["update_bookmark"] is False
    assert [
        (c.kwargs["start_date"], c.kwargs["end_date"]) for c in aggr.call_args_list
    ] == [("2017-01-15", "2017-01-31"), ("2017-02-01", "2017-02-10")]
    # no bookmark is changed, reindexing is left to the regular beat task
    reindex.assert_not_called()
    bookmark.assert_not_called()


def test_aggregate_requires_start_date_and_valid_range(test_app, mocker):
    aggr = mocker.patch("invenio_stats.tasks.aggregate_events")
    runner = CliRunner()

    assert runner.invoke(aggregate, []).exit_code != 0
    result = runner.invoke(
        aggregate, ["--start-date", "2017-02-01", "--end-date", "2017-01-01"]
    )
    assert result.exit_code != 0
    aggr.assert_not_called()


def test_migrated_events_have_no_updated_timestamp(mocker):
    """Without it the aggregator never skips a migrated bucket."""
    for module in (event_generator, videos_event_generator):
        assert "updated_timestamp" not in open(module.__file__).read()
