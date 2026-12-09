# -*- coding: utf-8 -*-
#
# Copyright (C) 2022-2026 CERN.
#
# CDS-RDM is free software; you can redistribute it and/or modify it under
# the terms of the MIT License; see LICENSE file for more details.

"""Builds all of a record's versions - ``MigrationEntry["versions"]``."""

from collections import OrderedDict

import arrow
from flask import current_app

from cds_migrator_kit.errors import ManualImportRequired
from cds_migrator_kit.rdm.records.transform.config import (
    EMPTY_PDF_CHECKSUM,
    FILE_SUBFORMATS_TO_DROP,
)
from cds_migrator_kit.rdm.records.transform.entities.version import RecordVersion


class RecordVersionsTransform:
    """Builds all of a record's versions - ``MigrationEntry["versions"]``.

    Orders the legacy file dumps chronologically and starts a new record
    version at every file upload (each file revision is its own upload). Each
    version is built via ``RecordVersion`` from its cumulative file set: lets
    say file A is uploaded in 2008 and file B in 2010 - version 1 holds only A,
    version 2 holds A and B. Likewise, if a new revision of A is uploaded
    later, that version holds the new A and the unchanged B, so each version's
    file list is a cumulative snapshot (latest revision per file at that point
    in time), not just its own delta. The legacy per-file version number does
    NOT decide the record version - only the creation date does. Access is
    computed over that same cumulative set, so a restricted file carried into
    a later version still counts (see ``RecordVersion``).

    Exception: when the record's DOI is external (not minted by our
    DataCite prefix - see ``RecordEntry._pids()``), we don't own/manage
    that DOI, so its legacy per-file version history is collapsed into a
    single RDM version holding every file, instead of one RDM version per
    legacy file revision - see ``_is_external_doi()``.

    CDS DataCite DOIs are the opposite: we do own them, so on multi-version
    records the DOI is moved off the shared body onto the latest version
    entry (``_assign_cds_doi_to_latest``) and load imports that as-is.
    """

    def __init__(
        self,
        raw_dump_entry,
        record,
        files_dump_dir,
        plots,
        migration_logger,
        has_ep_approval=False,
    ):
        """Constructor.

        :param raw_dump_entry: the original harvested legacy entry (needs
            "files").
        :param record: the already-built ``RecordEntry`` (needs
            ``access_status`` and ``body["metadata"]["publication_date"]``).
        :param files_dump_dir: local EOS mirror root for file content.
        :param plots: whether to keep Plot-type files.
        :param migration_logger: for skip/restriction logging.
        :param has_ep_approval: record is split at load by EP approval, so
            mixed public/restricted files in a version are allowed.
        """
        self.raw_dump_entry = raw_dump_entry
        self.record = record
        self.files_dump_dir = files_dump_dir
        self.plots = plots
        self.migration_logger = migration_logger
        self.has_ep_approval = has_ep_approval

    def build(self):
        """Group legacy files by version, build + carry files forward, return."""
        record_access = self.record.access_status

        # keep non-skipped raw file dumps only
        raw_file_dumps = []
        for file_dump in self.raw_dump_entry["files"]:
            if self._should_skip_file(file_dump):
                continue
            if self._is_empty_or_corrupt_file(file_dump):
                raise ManualImportRequired(
                    message="Empty/corrupt PDF detected; curator review required.",
                    field="files",
                    value=file_dump["full_name"],
                    stage="transform",
                    recid=str(file_dump["recid"]),
                    priority="critical",
                )
            raw_file_dumps.append(file_dump)

        # Every file upload (file revision) is its own version, in creation
        # order (then legacy file version and name, so the order is stable).
        # raw_file_dumps_by_version[n] holds only the file uploaded in step n
        # (nothing carried forward yet). Keys are sequential 1..N, they are NOT
        # the legacy file version numbers.
        ordered_file_dumps = sorted(
            raw_file_dumps,
            key=lambda fd: (
                arrow.get(fd["creation_date"]),
                fd["version"],
                fd["full_name"],
            ),
        )
        raw_file_dumps_by_version = OrderedDict(
            (n, [fd]) for n, fd in enumerate(ordered_file_dumps, start=1)
        )

        # Each version's date comes from its first (earliest) file.
        publication_dates = {
            v: arrow.get(fds[0]["creation_date"]).replace(tzinfo=None)
            for v, fds in raw_file_dumps_by_version.items()
        }

        if raw_file_dumps_by_version and self._is_external_doi():
            # collapse every upload into a single version holding the
            # latest revision of every file (see the carry-forward below, still
            # a no-op for one version) - its access/publication_date come from
            # the latest upload (i.e. the current state).
            latest_upload = max(raw_file_dumps_by_version)
            raw_file_dumps_by_version = OrderedDict(
                [(1, [fd for fds in raw_file_dumps_by_version.values() for fd in fds])]
            )
            publication_dates = {1: publication_dates[latest_upload]}

        # Build each version from its CUMULATIVE file set (its own files plus
        # every earlier version's latest file revision). Computing access over
        # the cumulative set - not just the version's new files - means a
        # restricted file carried into a later version is still seen by
        # RecordVersion.compute_access(), so a version that mixes it with a
        # public file hard-fails instead of silently going public.
        cumulative_raw_dumps = {}  # full_name -> latest raw dump seen so far
        versions = OrderedDict()
        for version_number, own_dumps in raw_file_dumps_by_version.items():
            for file_dump in own_dumps:
                cumulative_raw_dumps[file_dump["full_name"]] = file_dump
            versions[version_number] = RecordVersion(
                record_access=record_access,
                restrictions=self.raw_dump_entry["restrictions"],
                files_dump_dir=self.files_dump_dir,
                migration_logger=self.migration_logger,
                publication_date=publication_dates[version_number],
                raw_file_dumps=list(cumulative_raw_dumps.values()),
                has_ep_approval=self.has_ep_approval,
            ).build()

        if not versions:
            # Record has no files. Add metadata-only record as single version
            versions[1] = RecordVersion(
                record_access=record_access,
                restrictions=self.raw_dump_entry["restrictions"],
                files_dump_dir=self.files_dump_dir,
                migration_logger=self.migration_logger,
                publication_date=self.record.body["metadata"]["publication_date"],
            ).build()

        self._assign_cds_doi_to_latest(versions)
        return versions

    def _cds_doi(self):
        """Return the CDS DataCite DOI dict from the record body, or ``None``.

        Detection follows ``DATACITE_PREFIX`` on the identifier (same rule as
        ``RecordEntry._pids()``), not the provider label.
        """
        doi = (self.record.body.get("pids") or {}).get("doi")
        if not doi:
            return None
        prefix = current_app.config["DATACITE_PREFIX"]
        if doi.get("identifier", "").startswith(prefix):
            return doi
        return None

    def _assign_cds_doi_to_latest(self, versions):
        """Keep a CDS DataCite DOI only on the latest version.

        Multi-version records share one transformed body. Leaving the CDS DOI
        there would put it on every version at load. Move it onto the latest
        version entry so load can import as-is; single-version records keep
        the DOI on the body.
        """
        doi = self._cds_doi()
        if not doi or len(versions) <= 1:
            return

        pids = dict(self.record.body.get("pids") or {})
        pids.pop("doi", None)
        if pids:
            self.record.body["pids"] = pids
        else:
            self.record.body.pop("pids", None)

        latest = versions[max(versions)]
        latest_pids = dict(latest.get("pids") or {})
        latest_pids["doi"] = doi
        latest["pids"] = latest_pids

    def _is_external_doi(self):
        """Return True if this record's DOI isn't minted through our prefix.

        Mirrors the ``provider`` set in ``RecordEntry._pids()``
        (``"external"`` when the DOI doesn't start with
        ``current_app.config["DATACITE_PREFIX"]``); ``False`` (no
        collapsing) when the record has no DOI at all.
        """
        doi = self.record.body.get("pids", {}).get("doi", {})
        return doi.get("provider") == "external"

    @staticmethod
    def _is_empty_or_corrupt_file(file_dump):
        """Return True for the known empty/corrupt Ghostscript PDF stub."""
        return file_dump["checksum"] == EMPTY_PDF_CHECKSUM

    def _should_skip_file(self, file_dump):
        if file_dump["subformat"] in FILE_SUBFORMATS_TO_DROP:
            self.migration_logger.add_information(
                str(file_dump["recid"]),
                {
                    "message": f"File subformat {file_dump['subformat']} dropped.",
                    "value": file_dump["full_name"],
                },
            )
            return True

        if not self.plots and file_dump["type"] == "Plot":
            # skip figures if configuration says so
            self.migration_logger.add_information(
                str(file_dump["recid"]),
                {
                    "message": "Plot file dropped.",
                    "value": file_dump["full_name"],
                },
            )
            return True
        if file_dump["hidden"]:
            # skip hidden files
            self.migration_logger.add_information(
                str(file_dump["recid"]),
                {
                    "message": "Hidden file dropped.",
                    "value": file_dump["full_name"],
                },
            )
            return True
        return False
