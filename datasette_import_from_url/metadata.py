"""Public table attribution, separate from the private download settings."""

from urllib.parse import urlsplit

from pydantic import BaseModel, ConfigDict, field_validator


class TableMetadata(BaseModel):
    model_config = ConfigDict(
        extra="forbid", strict=True, str_strip_whitespace=True, str_max_length=16384
    )
    source_url: str = ""
    source: str = ""
    title: str = ""
    description: str = ""
    license: str = ""
    license_url: str = ""
    about: str = ""
    about_url: str = ""

    @field_validator("source_url", "license_url", "about_url")
    @classmethod
    def public_link(cls, value):
        if value:
            parts = urlsplit(value)
            if (
                parts.scheme not in ("http", "https")
                or not parts.hostname
                or parts.username is not None
                or "\\" in value
                or any(ord(c) < 32 for c in value)
            ):
                raise ValueError("Expected an HTTP or HTTPS link without credentials.")
        return value


def default_source_url(source):
    # Use the original link, before following redirects or resolving GitHub
    # file pages. Query strings, fragments and protected paths may be private.
    if source.headers or "?" in source.url or "#" in source.url:
        return ""
    return source.url


async def save_metadata(ds, source):
    changes = source.metadata.model_dump(exclude_unset=True)
    if source.table is None:
        changes.setdefault("source_url", default_source_url(source))
    for key, value in changes.items():
        if value:
            await ds.set_resource_metadata(
                source.database, source.table_name, key, value
            )
        elif source.table is not None:
            await ds.delete_resource_metadata(source.database, source.table_name, key)
