"""Platform adapters: the only platform-specific code in the skill.

Each adapter turns one platform's native control-plane JSON into the shared
`canonical.RunDescriptor`. Add a new platform by dropping a module here that
implements `to_canonical(raw, **overrides) -> RunDescriptor` and registering it
below. Everything downstream (collectors, comparison) stays untouched.
"""
from . import databricks, dataproc

REGISTRY = {
    "databricks": databricks,
    "dataproc": dataproc,
}


def get(platform):
    try:
        return REGISTRY[platform]
    except KeyError:
        raise ValueError(
            f"Unknown platform '{platform}'. Known: {', '.join(sorted(REGISTRY))}. "
            "Add an adapter module and register it in adapters/__init__.py."
        )
