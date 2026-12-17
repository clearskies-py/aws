from __future__ import annotations

import functools

import clearskies
import pytest

from clearskies_aws.contexts import LambdaAlb, LambdaSqsStandard, LambdaStepFunction


def endpoint():
    return clearskies.endpoints.Callable(lambda: {}, url="/")


def test_warm_up_runs_inside_lambda_with_injected_dependencies(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("AWS_LAMBDA_FUNCTION_NAME", "example-function")
    calls = []

    def warm_up(greeting, claims):
        calls.append((greeting, claims))

    LambdaAlb(
        endpoint(),
        bindings={"greeting": "hello"},
        warm_up=functools.partial(warm_up, claims={"sub": "warm-up"}),
    )

    assert calls == [("hello", {"sub": "warm-up"})]


def test_warm_up_passes_through_contexts_with_their_own_init(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("AWS_LAMBDA_FUNCTION_NAME", "example-function")
    calls = []

    LambdaSqsStandard(endpoint(), max_retries=2, warm_up=lambda: calls.append("sqs"))
    LambdaStepFunction(endpoint(), environment_keys=["KEY"], warm_up=lambda: calls.append("sfn"))

    assert calls == ["sqs", "sfn"]


def test_warm_up_reads_the_clearskies_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("AWS_LAMBDA_FUNCTION_NAME", raising=False)
    environment = clearskies.Environment("/nonexistent/.env")
    environment.set("AWS_LAMBDA_FUNCTION_NAME", "example-function")
    calls = []

    LambdaAlb(endpoint(), bindings={"environment": environment}, warm_up=lambda: calls.append("ran"))

    assert calls == ["ran"]


def test_warm_up_must_be_callable() -> None:
    with pytest.raises(TypeError, match="Callable"):
        LambdaAlb(endpoint(), warm_up="not-a-function")


def test_warm_up_is_skipped_outside_lambda(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("AWS_LAMBDA_FUNCTION_NAME", raising=False)
    calls = []

    LambdaAlb(endpoint(), warm_up=lambda: calls.append("ran"))

    assert calls == []


def test_failed_warm_up_is_logged_and_does_not_raise(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    monkeypatch.setenv("AWS_LAMBDA_FUNCTION_NAME", "example-function")

    def warm_up():
        raise ValueError("secret manager down")

    LambdaAlb(endpoint(), warm_up=warm_up)

    assert "Warm-up failed" in caplog.text
