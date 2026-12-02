# Copyright (c) 2026 Databricks, Inc.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Published dependency bounds of the wheel.

The pyarrow range is the only dependency metadata end-users resolve
against, so these tests read the installed distribution's
``Requires-Dist`` (what ``maturin develop`` / ``pip`` see) rather than
``pyproject.toml``.
"""

from __future__ import annotations

from importlib.metadata import requires

import pyarrow
import pytest
from packaging.requirements import Requirement


def pyarrow_requirement(environment: dict[str, str] | None = None) -> Requirement:
    """Return the wheel's PyArrow requirement for the given environment."""
    matching = [
        req
        for req in (Requirement(r) for r in requires("databricks-sql-kernel") or [])
        if req.name == "pyarrow"
        and (req.marker is None or req.marker.evaluate(environment))
    ]
    assert len(matching) == 1, (
        f"expected one active pyarrow requirement, got {matching}"
    )
    return matching[0]


def test_installed_pyarrow_satisfies_declared_range():
    req = pyarrow_requirement()
    assert req.specifier.contains(pyarrow.__version__, prereleases=True), (
        f"installed pyarrow {pyarrow.__version__} is outside the declared range {req.specifier}"
    )


@pytest.mark.parametrize(
    ("python_version", "accepted", "rejected"),
    [
        ("3.10", ["23.0.1", "24.0.0", "25.0.1"], ["23.0.0", "26.0.0"]),
        ("3.11", ["26.0.0", "26.0.1"], ["23.0.1", "25.0.1", "27.0.0"]),
    ],
)
def test_wheel_pyarrow_bounds(python_version, accepted, rejected):
    req = pyarrow_requirement(
        {"python_version": python_version, "python_full_version": f"{python_version}.0"}
    )
    for version in accepted:
        assert version in req.specifier
    for version in rejected:
        assert version not in req.specifier
