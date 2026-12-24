"""One task, nothing cut: an after_update hook that changes a value in place (decrypts a member) makes the next update of a part of it fail."""
from common import *


class Doc(dynamoxy.Model, table="docs"):
    id: Attr[str] = partition_key()
    profile: Attr[dict[str, str]] = field(default_factory=dict)
    secret: Attr[str] = field(default="")


async def main():
    for where in ("in place", "assigned"):
        def show(doc, context):
            if where == "in place":
                doc.profile["phone"] = doc.profile.get("phone", "").upper()
            else:
                doc.profile = {**doc.profile, "phone": doc.profile.get("phone", "").upper()}

        async def shown(doc, context):
            show(doc, context)

        client = testing.memory_client(tables=(Doc,))
        client.hooks.add("after_update", shown, Doc)
        docs = client.model(Doc)
        await docs.create(Doc(id="d1", profile={"phone": "abc"}))
        doc = await docs.get_or_raise(Doc.id.eq("d1"))
        print(f"{where:9}", [await outcome(docs.update(doc, Doc.profile["city"].set(str(i)))) for i in range(3)])


run(main)
