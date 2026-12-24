"""What the scripts of the findings share: a client whose next writes can be cut after or before they were applied."""
import asyncio, os, sys
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
import dynamoxy
from dynamoxy import Attr, F, field, partition_key, testing, updated_at, version  # noqa: F401
from network import Network


class User(dynamoxy.Model, table="users"):
    id: Attr[str] = partition_key()
    status: Attr[str] = field(default="active")
    note: Attr[str | None] = field(default=None)
    n: Attr[int] = field(default=0)
    tags: Attr[set[str]] = field(default_factory=set)


class Versioned(dynamoxy.Model, table="versioned"):
    id: Attr[str] = partition_key()
    status: Attr[str] = field(default="active")
    note: Attr[str | None] = field(default=None)
    n: Attr[int] = field(default=0)
    tags: Attr[set[str]] = field(default_factory=set)
    v: Attr[str] = version()


def setup(model=User):
    net = Network()
    client = testing.memory_client(tables=(User, Versioned), retry=dynamoxy.RetryPolicy.none())
    client.use(net)
    return net, client, client.model(model)


async def cut(net, call, plan="cancel-once-applied"):
    net.plans = [plan]
    try:
        await call
    except (asyncio.CancelledError, dynamoxy.WriteOutcomeUnknownError):
        pass
    net.plans = []


async def outcome(call):
    try:
        await call
    except dynamoxy.DynamoxyError as error:
        return type(error).__name__
    return "answered"


def stored(client, model=User):
    (item,) = [i for i in testing.items(client, model) if i["id"] == "u1"]
    return item


def run(main):
    print(os.path.dirname(dynamoxy.__file__))
    asyncio.run(main())
