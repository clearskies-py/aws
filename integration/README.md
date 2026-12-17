# Integration tests

These tests run the library against [AWS Emulator](https://docs.aws.amazon.com/emulator/latest/userguide/),
a local emulator of the AWS APIs. They need no AWS account and are skipped when `AWS_ENDPOINT_URL` is not set.
`conftest.py` stops the run if the endpoint is not the emulator (account `000000000000`).

## Run locally (macOS / Windows: Docker or Podman)

```bash
docker build --pull --no-cache -t aws-emulator integration
mkdir -p ~/.aws/emulator/9297
docker run -d --rm --name aws-emulator --read-only --cap-drop ALL --security-opt no-new-privileges \
  -e EMULATOR_TELEMETRY=off -e EMULATOR_LISTENER_PORT_RANGE=9298-9317 \
  -p 127.0.0.1:9297:9297 -p 127.0.0.1:9298-9317:9298-9317 \
  -v "$HOME/.aws/emulator/9297:/home/emulator/.aws/emulator/9297" aws-emulator
( . integration/emulator.env && uv run pytest integration )
docker stop aws-emulator   # state is in memory only; stopping clears it
```

On Linux, install the native package instead and run `aws-emulator -t off`
([guide](https://docs.aws.amazon.com/emulator/latest/userguide/getting-started-linux.html)).

`integration/emulator.env` unsets any real AWS credentials, so source it in a subshell as shown.

## Layout

One file per service. The context tests (`test_sqs.py`, `test_sns.py`, `test_step_functions.py`,
`test_http.py`, `test_websocket.py`, `test_lambda_invoke.py`, and the rotation test in `test_secrets.py`) wire the service to a small Lambda function in the emulator
(`capture_lambda` in `conftest.py`) that forwards every event it gets to a queue. The test then feeds that real
event to the clearskies context in-process. clearskies itself does not run inside the emulator's Lambda: its
runtime cannot load the C extensions that clearskies depends on.

HTTP APIs, WebSocket APIs and load balancers each get an endpoint on their own port. In Docker, the
`EMULATOR_LISTENER_PORT_RANGE` and the second `-p` above publish those ports (20 of them, so at most 20 such
resources per emulator run; restart the emulator to free them).
