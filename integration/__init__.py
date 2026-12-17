import clearskies
import pytest

# shortcut: remove once the actions work as column actions (and the xfail turns into an unexpected pass).
actions_bug = pytest.mark.xfail(
    strict=True,
    raises=clearskies.exceptions.MissingDependency,
    reason="clearskies calls column actions through di.call_function, which tries to inject `self` for an Action "
    "instance, and nothing injects the action's own properties (di, client)",
)
