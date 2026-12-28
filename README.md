# aioq

**Asyncio task queues for Python: define a task as a typed `async` function, and run it later, somewhere else.**

> [!NOTE]
> aioq is being built, following [this design](docs/issues/0001.md), and isn't ready to use. So far it
> has an in-memory broker, one for Google Cloud Tasks and one for pulling from Google Pub/Sub. The one
> for Cloud Tasks has been tried for real, and the one for Pub/Sub on Google's emulator. The `aioq`
> package on PyPI is an unrelated project.

The aim is a small library in which:

- a task is an ordinary `async def` function, checked by the type checker where it's queued and
  validated again where it runs;
- defining a task needs no broker, configuration or connection;
- brokers are pluggable, and may either call your web app (push) or be read by a worker (pull);
- aioq keeps no state of its own, so there's no database to run beside the broker.

## License

[Apache 2.0](LICENSE)
