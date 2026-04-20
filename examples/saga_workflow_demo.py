import asyncio

from actorflow.workflow import RetryPolicy, SagaBuilder


async def main() -> None:
    attempts = {"charge": 0}

    def charge(state):
        attempts["charge"] += 1
        if attempts["charge"] == 1:
            raise RuntimeError("temporary failure")
        return {"charged": True}

    workflow = (
        SagaBuilder("checkout")
        .add_step("reserve", lambda state: {"reserved": True}, compensation=lambda state: print("undo reserve"))
        .add_step("charge", charge, retry_policy=RetryPolicy(max_retries=1))
        .build()
    )

    result = await workflow.run({})
    print(result)


if __name__ == "__main__":
    asyncio.run(main())
