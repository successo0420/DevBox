from src.errors import error_envelope


def test_error_envelope_preserves_the_public_error_shape():
    assert error_envelope(
        "protected_container",
        "Container is protected",
        {"container": "database"},
    ) == {
        "error": {
            "code": "protected_container",
            "message": "Container is protected",
            "details": {"container": "database"},
        }
    }


def test_error_envelope_defaults_details_to_an_empty_object():
    assert error_envelope("not_found", "Not found") == {
        "error": {
            "code": "not_found",
            "message": "Not found",
            "details": {},
        }
    }
