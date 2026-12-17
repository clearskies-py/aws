import clearskies
import pytest

# shortcut: remove once clearskies-py/clearskies#140 is released and clear-skies is bumped here.
actions_bug = pytest.mark.xfail(
    strict=True,
    raises=clearskies.exceptions.MissingDependency,
    reason="clearskies calls column actions through di.call_function, which tries to inject `self` for an Action "
    "instance (fixed in clearskies-py/clearskies#140)",
)
