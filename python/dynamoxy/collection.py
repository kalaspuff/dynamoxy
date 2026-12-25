"""Collections: queries over several models that share a table (single-table design).

In single-table design one partition holds items of several entity types (a customer, their
orders and invoices). A collection reads them in one query and decodes each item into its model
by the type attribute (``_type``, set by ``entity=``, or the attribute of ``entity=FieldValue``)
or by the prefix of its sort key (``entity=SortKeyPrefix``)::

    customer_view = client.collection(Customer, Order, Invoice)
    for item in await customer_view.query(Order.customer_id.eq("c1")).all():
        match item:
            case Customer():
                ...
            case Order():
                ...
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any, Never

from dynamoxy.attributes import FieldPath
from dynamoxy.errors import ValidationError
from dynamoxy.expressions import F, KeyValue, or_
from dynamoxy.query import CollectionQuery, CollectionScan, ItemCheck
from dynamoxy.repository import (
    guard_partition,
    index_key_attributes,
    key_schema,
    projects_attribute,
    projects_every_field,
)
from dynamoxy.schema import schema_of

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence

    from dynamoxy.client import Client
    from dynamoxy.expressions import Condition
    from dynamoxy.repository import Repository
    from dynamoxy.schema import IndexSpec, ModelSchema

__all__ = ["Collection"]


class Collection[M]:
    """Several models of one table, read together (see the module documentation).

    Raises:
        TypeError: The models do not share a table or lack an entity type.
    """

    def __init__(self, client: Client, models: Sequence[type[M]]) -> None:
        if not models:
            raise TypeError("a collection needs at least one model")
        schemas = [schema_of(model) for model in models]
        tables = {schema.table for schema in schemas}
        if len(tables) != 1 or None in tables:
            raise TypeError(f"the models of a collection must share one table, got {sorted(map(str, tables))}")
        typed = [schema for schema in schemas if schema.type_attribute is not None and schema.entity is not None]
        prefixed = [schema for schema in schemas if schema.sort_key_prefix is not None]
        if len(typed) + len(prefixed) != len(schemas):
            raise TypeError(
                "every model of a collection needs entity=... (an entity name, dynamoxy.FieldValue(...) or "
                "dynamoxy.SortKeyPrefix(...)), so that its items can be told apart"
            )
        attributes = {schema.type_attribute for schema in typed}
        if len(attributes) > 1:
            raise TypeError("the models of a collection with entity names need the same type_attribute")
        self.client = client
        self.models: tuple[type[M], ...] = tuple(models)
        self.type_attribute: str | None = next(iter(attributes)) if attributes else None
        self._repositories: dict[str, Repository[Any]] = {}
        self._prefixes: dict[str, Repository[Any]] = {}
        for model, schema in zip(models, schemas, strict=True):
            if schema.sort_key_prefix is not None:
                if schema.sort_key_prefix in self._prefixes:
                    raise TypeError(f"two models of the collection have the sort key prefix {schema.sort_key_prefix!r}")
                self._prefixes[schema.sort_key_prefix] = client.model(model)
            else:
                assert schema.entity is not None
                other = self._repositories.get(schema.entity)
                if other is not None and other.model_class is not model:  # the same model twice is one
                    raise TypeError(
                        f"{other.model_class.__name__} and {model.__name__} store the same entity type, "
                        f"{schema.entity!r}, so the collection cannot tell their items apart: give it one of them "
                        "(a model of an older shape reads its items on its own, client.model(...))"
                    )
                self._repositories[schema.entity] = client.model(model)
        sorts = {schema.sort_key.attribute for schema in prefixed if schema.sort_key is not None}
        if len(sorts) > 1:
            raise TypeError("the models of a collection with sort key prefixes need the same sort key attribute")
        self.sort_attribute: str | None = next(iter(sorts)) if sorts else None
        self._first = next(iter((*self._repositories.values(), *self._prefixes.values())))
        self.table_name: str = self._first.table_name
        # The longest first: the first one that starts a sort key is the model's.
        self._by_prefix = tuple(sorted(self._prefixes.items(), key=lambda entry: -len(entry[0])))

    def _repository_of(self, item: dict[str, Any]) -> Repository[Any] | None:
        """The repository of the model an item belongs to, or ``None``."""
        if self.type_attribute is not None:
            entity = item.get(self.type_attribute)
            if entity is not None:
                repository = self._repositories.get(str(entity))
                if repository is not None or not self._prefixes:
                    return repository
        if self.sort_attribute is not None:
            value = item.get(self.sort_attribute)
            if isinstance(value, str):
                for prefix, repository in self._by_prefix:
                    if value.startswith(prefix):
                        # A model that is not of the collection may claim the item with a longer prefix.
                        return repository if repository.schema.other_entity(item) is None else None
        return None

    def _claimed_elsewhere(self) -> bool:
        """Whether models that are not of the collection claim items by longer prefixes that start with its own."""
        return any(
            not self._prefixes.keys() >= claims.prefixes.keys()
            for repository in self._prefixes.values()
            if (claims := repository.schema.rest_claims()) is not None
        )

    def _matches(self, item: dict[str, Any]) -> bool:
        return self._repository_of(item) is not None

    def _decode(self, item: dict[str, Any]) -> M:
        repository = self._repository_of(item)
        if repository is None:
            entity = item.get(self.type_attribute) if self.type_attribute is not None else None
            if entity is None and not self._prefixes and self.type_attribute is not None:
                raise TypeError(
                    f"an item read through this collection has no {self.type_attribute!r} attribute, so its entity "
                    "is unknown: read the table or an index that holds the type attribute (Projection.all(), or "
                    "an index created by dynamoxy 0.3 or later, which projects it)"
                )
            raise TypeError(f"item of unknown entity {entity!r} in a collection query")  # filtered out; defensive
        # As Repository._load(), without its check of whose item it is: _repository_of() made it.
        instance: M = repository.schema._decode(item, item, repository)
        repository._run_after_load(instance)
        return instance

    def _selection(self, schema: ModelSchema, spec: IndexSpec | None, *, query: bool) -> dict[str, Any]:
        """How a read keeps to the collection's items: a filter, or checks on the client.

        A filter may not name a key attribute that a query's key condition reads (DynamoDB refuses
        it): the sort key of the table for prefixes, an index key for a type attribute; such reads,
        and those that mix entity names with prefixes, or whose prefixes start a longer one of a
        model that is not of the collection, check each item on the client.
        """
        keys = (
            {spec.partition_key.attribute, *([spec.sort_key.attribute] if spec.sort_key else ())}
            if spec is not None
            else set(schema._key_attributes)
        )
        parts: list[Condition] = []
        filterable = True
        if self.type_attribute is not None:
            path = F(self.type_attribute)
            names = list(self._repositories)
            # IN takes at most 100 values: an OR of each 100 (a collection may have more models).
            known = or_(*(path.is_in(names[start : start + 100]) for start in range(0, len(names), 100)))
            if query and self.type_attribute in keys:
                filterable = False
            elif spec is None or projects_attribute(schema, spec, self.type_attribute):
                parts.append(known)
            else:
                parts.append(path.not_exists() | known)
        if self.sort_attribute is not None:
            if query and self.sort_attribute in keys:
                filterable = False
            else:
                parts.extend(F(self.sort_attribute).begins_with(prefix) for prefix in self._prefixes)
        claimed = self._claimed_elsewhere()
        if filterable and len(parts) == 1 and not claimed:
            return {"auto_filter": parts[0]}
        if filterable and not (self.type_attribute is not None and self._prefixes) and not claimed:
            return {"auto_filter": or_(*parts)}
        attributes = tuple(name for name in (self.type_attribute, self.sort_attribute) if name is not None)
        check = ItemCheck(attributes, self._matches)
        if filterable:
            # Items of prefixed models carry no type attribute: either part selects an item.
            return {"auto_filter": or_(*parts), "checks": (check,)}
        return {"checks": (check,)}

    def query(
        self, *values: KeyValue[Any], index: str | None = None, consistent: bool = False, **key_values: Never
    ) -> CollectionQuery[M]:
        """Every item of the collection's models in one partition.

        Give the partition key (``Order.pk.eq(...)``) or the fields of a model's key template
        (``Order.customer_id.eq("c1")``), as fields of any of the models. The key is made by the model whose
        field is given, as models may have partitions of different forms, or, when its key needs other fields too, by
        the first model that can make one. ``consistent=True`` reads with strong consistency (not on global secondary
        indexes).

        Raises:
            ValidationError: The model whose field is given refuses the value.
            ValueError: No model can make a key of the fields given, or none declares ``index``.
        """
        self._index_spec(index)
        named, owners = self._named_values(values, key_values, index)
        last_error: Exception | None = None
        refused: ValidationError | None = None
        unexpected: ValueError | None = None
        repositories = (*self._repositories.values(), *self._prefixes.values())
        for repository in sorted(repositories, key=lambda one: one.model_class not in owners):
            schema = repository.schema
            spec = schema.indexes.get(index) if index is not None else None
            if index is not None and spec is None:
                continue
            partition = spec.partition_key if spec is not None else schema.partition_key
            assert partition is not None
            remaining = dict(named)
            used: set[str] = set()
            try:
                value = schema._key_value(partition, remaining, [], used)
            except ValidationError as error:
                if repository.model_class in owners:
                    raise  # the model whose field was given refuses its value: another model's partition is not meant
                refused = refused or error  # a value a model refuses: the error to raise if none fits
                continue
            except ValueError as error:
                last_error = error
                continue
            leftover = set(remaining) - used
            if leftover:
                # Another model's key may need them all, whatever the order of the models.
                unexpected = unexpected or ValueError(
                    f"collection query: unexpected arguments {', '.join(sorted(leftover))}"
                )
                continue
            return CollectionQuery(
                self.client,
                self.table_name,
                decode=self._decode,
                models=self.models,
                index=index,
                global_index=spec is not None and spec.kind == "global",
                key_condition=F(partition.attribute) == value,
                consistent=consistent,
                key_names=index_key_attributes(schema, spec),
                empty=guard_partition(schema, partition.attribute, value),
                keys=key_schema(schema, spec, owner="collection query"),
                **self._selection(schema, spec, query=True),
                **self._completeness(spec),
            )
        if refused is not None:
            raise refused  # invalid input, as the models' own queries raise it, whatever their order
        if unexpected is not None:
            raise unexpected
        raise ValueError(f"collection query: cannot build the partition key from {sorted(named)}: {last_error}")

    def _named_values(
        self, values: tuple[Any, ...], key_values: Mapping[str, Any], index: str | None
    ) -> tuple[Mapping[str, Any], set[type[Any]]]:
        """The arguments of :meth:`query` by field name, and the models whose fields they are values of."""
        if not values:
            if key_values:
                schema, spec = self._index_spec(index)
                schema.refuse_untyped_key((), "collection query", spec)
            return {}, set()
        if key_values:
            raise TypeError("collection query: give the key as values of fields only")
        named: dict[str, Any] = {}
        owners: set[type[Any]] = set()
        for value in values:
            schema = self._first.schema
            schema.refuse_condition(value, "query")
            path = value.path if type(value) is KeyValue else None
            if isinstance(path, FieldPath):
                owner = path.model
                heirs = [model for model in self.models if issubclass(model, owner)]
                found = next((model for model in heirs if model is owner), next(iter(heirs), None))
                if found is None:
                    names = ", ".join(model.__name__ for model in self.models)
                    raise ValueError(
                        f"collection query: {owner.__name__}.{path.field_name} is a field of none of its models "
                        f"({names})"
                    )
                schema = schema_of(found)
                owners.add(found)
            for name, given in schema.named_values((value,)).items():
                if name in named:
                    raise ValueError(f"collection query: the key has two values for {name}")
                named[name] = given
        return named, owners

    def scan(self, *, index: str | None = None, consistent: bool = False) -> CollectionScan[M]:
        """Every item of the collection's models in the table.

        ``consistent=True`` reads with strong consistency (not on global secondary indexes).

        Raises:
            ValueError: No model of the collection declares ``index``.
        """
        schema, spec = self._index_spec(index)
        return CollectionScan(
            self.client,
            self.table_name,
            decode=self._decode,
            models=self.models,
            index=index,
            global_index=spec is not None and spec.kind == "global",
            consistent=consistent,
            key_names=index_key_attributes(schema, spec),
            **self._selection(schema, spec, query=False),
            **self._completeness(spec),
        )

    def _completeness(self, spec: IndexSpec | None) -> dict[str, Any]:
        """How reads of an index get complete items of every model of the collection."""
        if spec is None:
            return {}
        complete = all(
            spec.name not in repository.schema.indexes
            or projects_every_field(repository.schema, repository.schema.indexes[spec.name])
            for repository in (*self._repositories.values(), *self._prefixes.values())
        )
        if complete:
            return {}
        return {"partial": True} if spec.kind == "global" else {"select_all": True}

    def _index_spec(self, index: str | None) -> tuple[ModelSchema, IndexSpec | None]:
        """The declaration of ``index`` by one of the models, and that model's schema."""
        if index is None:
            return self._first.schema, None
        repositories = (*self._repositories.values(), *self._prefixes.values())
        for repository in repositories:
            spec = repository.schema.indexes.get(index)
            if spec is not None:
                return repository.schema, spec
        names = ", ".join(repository.model_class.__name__ for repository in repositories)
        known = ", ".join(sorted({name for repository in repositories for name in repository.schema.indexes})) or "none"
        raise ValueError(f"no model of the collection ({names}) has an index {index!r} (indexes: {known})")
