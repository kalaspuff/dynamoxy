"""One task, nothing cut: 1 -> True (or 0 -> False) in a map or list of any values is a change that changes() lists and an update() drops."""
from common import *


class Settings(dynamoxy.Model, table="settings"):
    id: Attr[str] = partition_key()
    options: Attr[dict[str, object]] = field(default_factory=dict)
    n: Attr[int] = field(default=0)


async def main():
    for first, then in ((0, False), (1, True), (True, 1), (1, 2)):
        client = testing.memory_client(tables=(Settings,))
        rows = client.model(Settings)
        row = await rows.create(Settings(id="s1", options={"dark": first}))
        row.options["dark"] = then
        listed = [str(one.path) for one in dynamoxy.changes(row)]
        await rows.update(row, Settings.n.add(1))
        await rows.save(row)
        print(f"{first!r:5} -> {then!r:5} changes() {listed}, after update() and save() stored {testing.items(client, Settings)[0]['options']['dark']!r}, wanted {then!r}")


run(main)
