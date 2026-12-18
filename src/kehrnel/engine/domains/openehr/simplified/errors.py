from __future__ import annotations


class SimplifiedFormatError(ValueError):
    """An actionable error in a template-scoped composition representation."""

    def __init__(
        self, path: str, message: str, code: str = "OPENEHR_SIMPLIFIED_INVALID"
    ):
        self.path = path
        self.message = message
        self.code = code
        super().__init__(f"{path}: {message}")

    def as_dict(self):
        return {"code": self.code, "path": self.path, "message": self.message}
