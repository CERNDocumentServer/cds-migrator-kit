..
    Copyright (C) 2018 CERN.
    cds-migrator-kit is free software; you can redistribute it and/or modify it
    under the terms of the MIT License; see LICENSE file for more details.

==================
 cds-migrator-kit
==================

Installation
============

The project is managed with `uv <https://docs.astral.sh/uv/>`_. ``uv sync`` creates
``.venv`` and installs the locked dependencies (``uv.lock``) into it. Activate it to
use the commands below directly (or prefix them with ``uv run``):

.. code-block:: bash

    source .venv/bin/activate

.. note::

    ``uv sync`` makes the environment match exactly the extras you ask for and
    removes the other ones. Always pass all the extras you need, f.e.
    ``uv sync --extra rdm --extra tests``.

Default Installation (without RDM or Videos)
---------------------------------------------
To install the package without RDM or videos, run:

.. code-block:: bash

    uv sync

Installation for RDM
----------------------
To install the package with RDM, run:

.. code-block:: bash

    uv sync --extra rdm

To see available RDM commands, run:

.. code-block:: bash

    invenio migration --help

Installation for Videos
-----------------------
To install the package with cds-videos, run:

.. code-block:: bash

    uv sync --extra videos

To see available videos commands, run:

.. code-block:: bash

    invenio migration videos --help

Running Tests Locally
=====================

For RDM
--------
Install rdm and test dependencies:

.. code-block:: bash

    uv sync --extra rdm --extra tests


Run the rdm tests:

.. code-block:: bash

    ./run-tests.sh rdm

For Videos
----------
Install videos and test dependencies:

.. code-block:: bash

    uv sync --extra videos --extra tests

Run the video tests:

.. code-block:: bash

    ./run-tests.sh videos


To run the interface:
=====================
.. code-block:: bash
    
    gunicorn -b :8080 --timeout 120 --graceful-timeout 60 cds_migrator_kit.app:app

