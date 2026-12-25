# 0068: An upsert goes by the item's values

Status: Accepted

## Context

An `update()` renders the derived attributes whose fields it changes, and reads the item for the other fields of their templates. An
upsert also has to give a new item the attributes whose fields no action changes. It made them of the defaults, with `if_not_exists`. An item
that was stored before the model had the template lacks the attribute, so it got one made of a default beside its own value: `title="Old"` with
`title_key="TITLE#t"` (#560). Its index then finds the item under a title that it never had, and no error says so.

An update by key also read the item when the template needed a field that the key itself gives (#546): one round trip more for each status
change of a table with the tenant in its index keys.

## Decision

* **What the key and the actions give is known.** The key's own fields, those read from it (`from_key`), and those given for a templated key count, unless the
  template formats them so that the key holds a part only (`{at:%Y-%m}`). No update reads the item for them.
* **An upsert writes on condition that there is no item, or that it has the derived attributes** which it makes of anything else, and the
  fields it made them of. A refused one reads the item, renders what is missing from the item's values, and writes on condition that these are unchanged,
  as any update does.
* **With a token, or in a transaction, the item is read first**: a canceled request cannot be sent again with other conditions (ADR 0056). The condition is the
  same whether there was no item or one that has the attributes, so a repeat with the token stays the same request.
* An attribute that a new item would not get either (its field reads `None`, or a default that is made of values that the upsert does not know) is left as it is.

## Considered

* Reading the item first in every such upsert: a counter by key of a model with an index on a template would cost a read each time, for items that
  lack nothing.
* Leaving the attribute out when a default is in it: a new item would be missing from its index.

## Consequences

* An item stored before the template costs one refused write and one read, once: it has the attributes then.
* An `UpdateItem` of an upsert has a condition where it had none. In a transaction, a canceled one says which item changed.
