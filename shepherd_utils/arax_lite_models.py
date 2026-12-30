"""EXPERIMENTS ``lite_models`` and ``lazy_attributes``: ARAX's object model
(shepherd_utils/arax/openapi_server/models) with the same behaviour and less
work.

The generated classes build two schema dicts in every ``__init__``, so each of
the hundreds of thousands of attributes in a large answer carries its own copy
of the same 16 entries, and converting to and from dicts walks that schema,
checking types, for every field of every object.

``lite_models``: one schema per class, and ``from_dict`` / ``to_dict`` with the
type checks done once, at install time.

``lazy_attributes``: an edge keeps its attributes as the dicts they arrived as.
Reading ``edge.attributes`` wraps them in objects that read and write those
dicts; an edge whose attributes nothing read is written back as it came.
"""

import ast
import importlib
import inspect
import pkgutil
import textwrap

from shepherd_utils.arax.openapi_server import models, typing_utils, util
from shepherd_utils.arax.openapi_server.models.attribute import Attribute
from shepherd_utils.arax.openapi_server.models.base_model_ import Model
from shepherd_utils.arax.openapi_server.models.edge import Edge

_SCALARS = frozenset((str, int, float, bool))
_loaders: dict = {}
_generic_deserialize_model = util.deserialize_model
_generic_to_dict = Model.to_dict


# ------------------------------------------------------------------- schemas
def _share_schema(cls) -> None:
    """Move the schema dicts ``cls.__init__`` builds to the class."""
    init = cls.__dict__.get("__init__")
    if init is None:
        return
    source = textwrap.dedent(inspect.getsource(init))
    if "self.__" in source:  # name mangling needs the class body
        return
    sample = cls()
    tree = ast.parse(source)
    function = tree.body[0]
    function.body = [
        statement
        for statement in function.body
        if not (
            isinstance(statement, ast.Assign)
            and isinstance(statement.targets[0], ast.Attribute)
            and statement.targets[0].attr in ("openapi_types", "attribute_map")
        )
    ] or [ast.Pass()]
    names: dict = {}
    exec(compile(tree, inspect.getsourcefile(cls), "exec"), init.__globals__, names)
    cls.__init__ = names["__init__"]
    cls.openapi_types = sample.openapi_types
    cls.attribute_map = sample.attribute_map


def _setter(cls, attr: str):
    """("plain", None is refused) for a property that only stores its value;
    ("other", None) for one whose setter has to run."""
    prop = getattr(cls, attr, None)
    # A leading underscore (AttributeConstraint._not) is stored name-mangled
    if attr.startswith("_") or not isinstance(prop, property) or prop.fset is None:
        return "other", None
    tree = ast.parse(textwrap.dedent(inspect.getsource(prop.fset)))
    body = [
        s
        for s in tree.body[0].body
        if not (isinstance(s, ast.Expr) and isinstance(s.value, ast.Constant))
    ]
    required = False
    if len(body) == 2 and ast.unparse(body[0]).startswith(f"if {attr} is None:\n"):
        required, body = True, body[1:]
    if len(body) == 1 and ast.unparse(body[0]) == f"self._{attr} = {attr}":
        return "plain", required
    return "other", None


# ----------------------------------------------------------------- from_dict
def _converter(kind):
    if kind in _SCALARS:

        def scalar(value):
            if value is None or type(value) is kind:
                return value
            return util._deserialize_primitive(value, kind)

        return scalar
    if kind is object:
        return lambda value: value
    if typing_utils.is_generic(kind):
        if typing_utils.is_list(kind):
            item = _converter(kind.__args__[0])
            return lambda value: None if value is None else [item(v) for v in value]
        if typing_utils.is_dict(kind):
            item = _converter(kind.__args__[1])
            return lambda value: (
                None if value is None else {k: item(v) for k, v in value.items()}
            )
    elif isinstance(kind, type) and issubclass(kind, Model):
        return lambda value: None if value is None else load(value, kind)
    return lambda value: util._deserialize(value, kind)


def _build_loader(cls):
    schema = cls()
    if not schema.openapi_types:
        return lambda data: data
    fields = []
    for attr, kind in schema.openapi_types.items():
        how, required = _setter(cls, attr)
        private = f"_{attr}" if how == "plain" else None
        fields.append(
            (schema.attribute_map[attr], attr, private, required, _converter(kind))
        )

    def loader(data):
        instance = cls()
        if not isinstance(data, (dict, list)):
            return instance
        state = instance.__dict__
        for key, attr, private, required, convert in fields:
            if key in data:
                value = convert(data[key])
                if private is None or (required and value is None):
                    setattr(instance, attr, value)
                else:
                    state[private] = value
        return instance

    return loader


def load(data, cls):
    """``util.deserialize_model``, compiled per class."""
    loader = _loaders.get(cls)
    if loader is None:
        loader = _loaders[cls] = _build_loader(cls)
    return loader(data)


# ------------------------------------------------------------------- to_dict
def _item(value):
    if type(value) in _SCALARS:
        return value
    return value.to_dict() if hasattr(value, "to_dict") else value


def _entry(value):
    """A value of a dict member: a list or dict of models is converted too."""
    if isinstance(value, list):
        return [_item(v) for v in value]
    if isinstance(value, dict):
        return {k: _item(v) for k, v in value.items()}
    return _item(value)


def to_dict(self) -> dict:
    """``Model.to_dict``, without a lookup of each item's class."""
    result = {}
    for attr in self.openapi_types:
        value = getattr(self, attr)
        if value is None:
            continue
        if type(value) in _SCALARS:
            result["not" if attr == "_not" else attr] = value
        elif isinstance(value, list):
            result[attr] = [_item(v) for v in value]
        elif hasattr(value, "to_dict"):
            result[attr] = value.to_dict()
        elif isinstance(value, dict):
            result[attr] = {k: _entry(v) for k, v in value.items()}
        else:
            result["not" if attr == "_not" else attr] = value
    return result


# ----------------------------------------------------------- lazy attributes
_ATTRIBUTE_KEYS = frozenset(
    (
        "attribute_type_id",
        "original_attribute_name",
        "value",
        "value_type_id",
        "attribute_source",
        "value_url",
        "description",
        "attributes",
    )
)


def _clean(attribute: dict) -> bool:
    """Whether ``Attribute.from_dict(attribute).to_dict()`` is the dict itself:
    it holds only known, set members of the right type."""
    for key, value in attribute.items():
        if key not in _ATTRIBUTE_KEYS:
            return False
        if type(value) is not str and (value is None or key != "value"):
            return False
    return True


def _member(key: str) -> property:
    def get(self):
        return self._raw.get(key)

    def put(self, value):
        self._raw[key] = value

    return property(get, put)


class AttributeView(Attribute):
    """An ``Attribute`` that reads and writes the dict it came as."""

    def __init__(self, raw: dict):
        self._raw = raw

    attribute_type_id = _member("attribute_type_id")
    original_attribute_name = _member("original_attribute_name")
    value = _member("value")
    value_type_id = _member("value_type_id")
    attribute_source = _member("attribute_source")
    value_url = _member("value_url")
    description = _member("description")

    attributes = _member("attributes")


def _install_lazy_attributes() -> None:
    AttributeView.to_dict = to_dict
    load_eagerly = _build_loader(Edge)

    def load_edge(data):
        attributes = data.get("attributes") if isinstance(data, dict) else None
        if not attributes:
            return load_eagerly(data)
        edge = load_eagerly({k: v for k, v in data.items() if k != "attributes"})
        edge._raw_attributes = attributes
        return edge

    def get(self):
        raw = self.__dict__.pop("_raw_attributes", None)
        if raw is not None:
            self._attributes = [
                AttributeView(dict(a)) if _clean(a) else load(a, Attribute) for a in raw
            ]
        return self._attributes

    def put(self, attributes):
        self.__dict__.pop("_raw_attributes", None)
        self._attributes = attributes

    def edge_to_dict(self):
        raw = self.__dict__.get("_raw_attributes")
        if raw is None:
            return to_dict(self)
        del self._raw_attributes  # to_dict sees an edge without attributes
        try:
            result = to_dict(self)
        finally:
            self._raw_attributes = raw
        result["attributes"] = [
            a if _clean(a) else load(a, Attribute).to_dict() for a in raw
        ]
        return result

    Edge.attributes = property(get, put)
    Edge.to_dict = edge_to_dict
    _loaders[Edge] = load_edge


_installed = False


def install(lazy_attributes: bool = False) -> None:
    global _installed
    if _installed:
        return
    _installed = True
    for module in pkgutil.iter_modules(models.__path__):
        importlib.import_module(f"{models.__name__}.{module.name}")
    pending = Model.__subclasses__()
    while pending:
        cls = pending.pop()
        pending += cls.__subclasses__()
        if cls is not AttributeView and cls.__module__.startswith(models.__name__):
            _share_schema(cls)
    Model.to_dict = to_dict
    util.deserialize_model = lambda data, klass: load(data, klass)
    if lazy_attributes:
        _install_lazy_attributes()
