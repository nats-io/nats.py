"""Tests for message module."""

from collections.abc import MutableMapping

import pytest
from nats.client.message import Headers, Status


def test_headers_init():
    """Test Headers initialization."""
    # Single string value gets converted to a single-item list
    headers = Headers({"key1": "value1"})
    assert headers.get("key1") == "value1"
    assert headers.get_all("key1") == ["value1"]

    # List value stays as list
    headers = Headers({"key2": ["value2", "value3"]})
    assert headers.get("key2") == "value2"
    assert headers.get_all("key2") == ["value2", "value3"]

    # Mixed values
    headers = Headers({"key1": "value1", "key2": ["value2", "value3"]})
    assert headers.get("key1") == "value1"
    assert headers.get_all("key1") == ["value1"]
    assert headers.get("key2") == "value2"
    assert headers.get_all("key2") == ["value2", "value3"]

    # Names differing only in case are distinct headers
    headers = Headers({"Trace-Id": "a", "trace-id": "b"})
    assert headers.asdict() == {"Trace-Id": ["a"], "trace-id": ["b"]}

    # Empty / None init
    assert Headers().asdict() == {}
    assert Headers(None).asdict() == {}

    # Iterable of tuples
    headers = Headers([("a", "1"), ("b", ["2", "3"])])
    assert headers.get("a") == "1"
    assert headers.get_all("b") == ["2", "3"]

    # Invalid header values
    with pytest.raises(TypeError):
        Headers({"key1": 123})  # type: ignore[dict-item]

    with pytest.raises(ValueError, match="must be strings"):
        Headers({"key1": ["value1", 123]})  # type: ignore[list-item]

    # An empty value list would leave the mapping in an invalid state
    with pytest.raises(ValueError, match="must not be empty"):
        Headers({"key1": []})


def test_headers_get():
    """Test Headers.get() method."""
    # Single string value
    headers = Headers({"key1": "value1"})
    assert headers.get("key1") == "value1"

    # First value from list
    headers = Headers({"key2": ["value2", "value3"]})
    assert headers.get("key2") == "value2"
    assert headers["key2"] == "value2"

    # Lookup is case-sensitive
    assert headers.get("Key2") is None

    # Non-existent key returns None
    assert headers.get("nonexistent") is None

    # Default value
    headers = Headers({"key1": "value1"})
    assert headers.get("nonexistent", "fallback") == "fallback"
    assert headers.get("key1", "fallback") == "value1"


def test_headers_get_all():
    """Test Headers.get_all() method."""
    # Single string value becomes a list
    headers = Headers({"key1": "value1"})
    assert headers.get_all("key1") == ["value1"]

    # List remains as is
    headers = Headers({"key2": ["value2", "value3"]})
    assert headers.get_all("key2") == ["value2", "value3"]

    # Non-existent key returns empty list
    assert headers.get_all("nonexistent") == []

    # Lookup is case-sensitive
    assert headers.get_all("KEY2") == []


def test_headers_equality():
    """Test Headers equality comparison."""
    headers1 = Headers({"key1": "value1", "key2": ["value2", "value3"]})
    headers2 = Headers({"key1": "value1", "key2": ["value2", "value3"]})
    headers3 = Headers({"key1": "different", "key2": ["value2", "value3"]})

    assert headers1 == headers2
    assert headers1 != headers3
    assert headers1 != "not a headers object"

    # Names are compared case-sensitively
    assert Headers({"Trace-ID": "abc"}) != Headers({"trace-id": "abc"})

    # Value order within a key is significant
    assert Headers({"key": ["a", "b"]}) != Headers({"key": ["b", "a"]})


def test_status_creation():
    """Test creating Status objects."""
    # Test with code only
    status = Status(code="200")
    assert status.code == "200"
    assert status.description is None

    # Test with code and description
    status = Status(code="503", description="No Responders")
    assert status.code == "503"
    assert status.description == "No Responders"


def test_status_string_representation():
    """Test Status string conversion."""
    # With description
    status = Status(code="503", description="No Responders")
    assert str(status) == "503: No Responders"

    # Without description
    status = Status(code="200")
    assert str(status) == "200"

    # Empty description should be treated as None
    status = Status(code="400", description="")
    assert str(status) == "400"


def test_status_equality():
    """Test Status equality comparison."""
    status1 = Status(code="503", description="No Responders")
    status2 = Status(code="503", description="No Responders")
    status3 = Status(code="503", description="Service Unavailable")
    status4 = Status(code="400", description="No Responders")

    # Same code and description should be equal
    assert status1 == status2

    # Different description should not be equal
    assert status1 != status3

    # Different code should not be equal
    assert status1 != status4

    # Should not be equal to non-Status objects
    assert status1 != "503: No Responders"
    assert status1 != 503


def test_status_common_codes():
    """Test common status codes."""
    # Success
    success = Status(code="200", description="OK")
    assert str(success) == "200: OK"

    # Bad Request
    bad_request = Status(code="400", description="Bad Request")
    assert str(bad_request) == "400: Bad Request"

    # No Responders
    no_responders = Status(code="503", description="No Responders")
    assert str(no_responders) == "503: No Responders"

    # Server Error
    server_error = Status(code="500", description="Internal Server Error")
    assert str(server_error) == "500: Internal Server Error"


def test_headers_set():
    """Test Headers.set() method."""
    # Set a new header
    headers = Headers({})
    headers.set("key1", "value1")
    assert headers.get("key1") == "value1"
    assert headers.get_all("key1") == ["value1"]

    # Replace existing header
    headers.set("key1", "new_value")
    assert headers.get("key1") == "new_value"
    assert headers.get_all("key1") == ["new_value"]

    # Replace header with multiple values
    headers = Headers({"key2": ["value1", "value2", "value3"]})
    headers.set("key2", "single_value")
    assert headers.get("key2") == "single_value"
    assert headers.get_all("key2") == ["single_value"]

    # Case-sensitive: setting "Key1" leaves "key1" alone
    headers = Headers({"key1": "lowercase"})
    headers.set("Key1", "new_value")
    assert headers.get("key1") == "lowercase"
    assert headers.get("Key1") == "new_value"
    assert len(headers) == 2


def test_headers_delete():
    """Test deleting headers via ``del`` (case-sensitive)."""
    # Delete existing header
    headers = Headers({"key1": "value1", "key2": "value2"})
    del headers["key1"]
    assert headers.get("key1") is None
    assert headers.get("key2") == "value2"

    # Deleting a non-existent header raises KeyError; pop with a default is silent
    with pytest.raises(KeyError):
        del headers["nonexistent"]
    assert headers.pop("nonexistent", None) is None
    assert headers.get("key2") == "value2"

    # Delete header with multiple values
    headers = Headers({"key3": ["value1", "value2", "value3"]})
    del headers["key3"]
    assert headers.get("key3") is None
    assert headers.get_all("key3") == []

    # Case-sensitive delete: only the exact name is removed
    headers = Headers({"Content-Type": "application/json", "content-type": "text/plain"})
    del headers["content-type"]
    assert "Content-Type" in headers
    assert len(headers) == 1
    with pytest.raises(KeyError):
        del headers["CONTENT-TYPE"]


def test_headers_delete_method():
    """Test Headers.delete() mirrors dict.pop (case-sensitive)."""
    # Returns the first value and removes the header
    headers = Headers({"key1": "value1", "key2": ["a", "b"]})
    assert headers.delete("key1") == "value1"
    assert "key1" not in headers
    assert headers.delete("key2") == "a"
    assert "key2" not in headers

    # Case-sensitive
    headers = Headers({"Content-Type": "application/json"})
    assert headers.delete("content-type", None) is None
    assert len(headers) == 1
    assert headers.delete("Content-Type") == "application/json"
    assert len(headers) == 0

    # Missing key raises KeyError unless a default is given
    with pytest.raises(KeyError):
        headers.delete("nonexistent")
    assert headers.delete("nonexistent", None) is None
    assert headers.delete("nonexistent", "fallback") == "fallback"


def test_headers_append():
    """Test Headers.append() method."""
    # Append to non-existent header (creates new)
    headers = Headers({})
    headers.append("key1", "value1")
    assert headers.get("key1") == "value1"
    assert headers.get_all("key1") == ["value1"]

    # Append to existing header
    headers.append("key1", "value2")
    assert headers.get("key1") == "value1"
    assert headers.get_all("key1") == ["value1", "value2"]

    # Append multiple times
    headers.append("key1", "value3")
    assert headers.get_all("key1") == ["value1", "value2", "value3"]

    # Case-sensitive, case-preserving append: a differently cased name is
    # a separate header, stored exactly as given
    headers = Headers({"Content-Type": "application/json"})
    headers.append("content-type", "text/plain")
    assert headers.get_all("Content-Type") == ["application/json"]
    assert headers.get_all("content-type") == ["text/plain"]
    assert list(headers) == ["Content-Type", "content-type"]


def test_headers_operations_integration():
    """Test combining set, del, and append operations."""
    headers = Headers({})

    # Build headers using operations
    headers.set("X-Custom", "value1")
    headers.append("X-Custom", "value2")
    headers.set("Authorization", "Bearer token")
    headers.append("Accept", "application/json")
    headers.append("Accept", "text/plain")

    assert headers.get_all("X-Custom") == ["value1", "value2"]
    assert headers.get("Authorization") == "Bearer token"
    assert headers.get_all("Accept") == ["application/json", "text/plain"]

    # Delete one header
    del headers["Authorization"]
    assert headers.get("Authorization") is None

    # Set replaces multi-value header
    headers.set("Accept", "application/xml")
    assert headers.get_all("Accept") == ["application/xml"]


def test_headers_is_mutable_mapping():
    """Headers implements the MutableMapping interface."""
    headers = Headers({"Content-Type": "application/json", "X-Trace": "abc"})
    assert isinstance(headers, MutableMapping)

    # __len__
    assert len(headers) == 2

    # __contains__ (case-sensitive)
    assert "Content-Type" in headers
    assert "content-type" not in headers
    assert "CONTENT-TYPE" not in headers
    assert "missing" not in headers
    assert 123 not in headers  # type: ignore[operator]

    # __iter__ preserves the casing
    assert sorted(headers) == ["Content-Type", "X-Trace"]

    # __getitem__ is case-sensitive
    assert headers["Content-Type"] == "application/json"
    with pytest.raises(KeyError):
        _ = headers["content-type"]

    # KeyError on missing
    with pytest.raises(KeyError):
        _ = headers["missing"]

    # __setitem__
    headers["X-New"] = "1"
    assert headers["X-New"] == "1"
    assert "x-new" not in headers

    # __delitem__ is case-sensitive
    with pytest.raises(KeyError):
        del headers["x-trace"]
    del headers["X-Trace"]
    assert "X-Trace" not in headers

    # update from a dict
    headers.update({"Accept": "text/plain"})
    assert headers["Accept"] == "text/plain"

    # dict() over a MutableMapping yields {key: first_value}
    headers = Headers({"Content-Type": ["a", "b"]})
    assert dict(headers) == {"Content-Type": "a"}


def test_headers_inherited_mixins_are_case_sensitive():
    """The inherited setdefault/pop/clear mixins match names exactly like the rest."""
    headers = Headers({"Content-Type": "application/json"})

    # setdefault returns the existing value for the exact key
    assert headers.setdefault("Content-Type", "ignored") == "application/json"
    assert len(headers) == 1

    # setdefault inserts a differently-cased key as its own header
    assert headers.setdefault("content-type", "v") == "v"
    assert list(headers) == ["Content-Type", "content-type"]

    # pop is case-sensitive, returns the first value, and removes the key
    headers = Headers({"Key": ["a", "b"]})
    with pytest.raises(KeyError):
        headers.pop("key")
    assert headers.pop("key", None) is None
    assert headers.pop("Key") == "a"
    assert "Key" not in headers

    # clear empties the mapping
    headers = Headers({"a": "1", "b": "2"})
    headers.clear()
    assert len(headers) == 0
    assert list(headers) == []


def test_headers_case_sensitive_lookup_case_preserved_iteration():
    """Lookup matches names exactly and iteration preserves their casing."""
    headers = Headers({"Trace-ID": "abc"})
    assert headers["Trace-ID"] == "abc"
    assert headers.get("trace-id") is None
    assert headers.get_all("TRACE-ID") == []
    assert "trace-id" not in headers

    # Iteration preserves the casing the user wrote
    assert list(headers) == ["Trace-ID"]
    assert list(headers.keys()) == ["Trace-ID"]

    # Setting with a different case adds a second header
    headers.set("trace-id", "def")
    assert headers["Trace-ID"] == "abc"
    assert headers["trace-id"] == "def"
    assert list(headers) == ["Trace-ID", "trace-id"]


def test_headers_multi_items():
    """multi_items yields every value, items yields first value."""
    headers = Headers({"X-Multi": ["a", "b", "c"], "X-Single": "x"})
    items = sorted(headers.items())
    assert items == [("X-Multi", "a"), ("X-Single", "x")]

    multi = sorted(headers.multi_items())
    assert multi == [("X-Multi", "a"), ("X-Multi", "b"), ("X-Multi", "c"), ("X-Single", "x")]


def test_headers_asdict_preserves_case_and_lists():
    headers = Headers({"Content-Type": "application/json"})
    headers.append("Content-Type", "text/plain")
    headers.append("content-type", "text/html")
    assert headers.asdict() == {"Content-Type": ["application/json", "text/plain"], "content-type": ["text/html"]}


def test_headers_copy_preserves_multi_values():
    """Constructing Headers from another Headers keeps multi-valued entries."""
    original = Headers({"X-Multi": ["a", "b"], "X-Single": "x"})
    copy = Headers(original)
    assert copy.get_all("X-Multi") == ["a", "b"]
    assert copy.asdict() == {"X-Multi": ["a", "b"], "X-Single": ["x"]}
    assert copy == original
