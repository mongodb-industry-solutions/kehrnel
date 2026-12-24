"""Reverse transformer for CompositionFlattener outputs (pi-only)."""
from __future__ import annotations

from typing import Any, Dict, List, Optional
from datetime import datetime, timezone

from .encoding import PathCodec
from .identity import node_identity
from .flattener import CompositionFlattener


class CompositionUnflattener:
    """
    Rebuild nested composition from flattened base document.

    Expected node fields (post field-map):
      - p  : leaf-to-root encoded path segments joined by separator
      - kp : key path chain (list[str]); kp[0] is the parent attribute name
      - pi : leaf-to-root list instance chain aligned with p segments
            pi[i] is list index for segment i, or -1 if not a list element.
            pi may be omitted if all values are -1.
      - data : payload for that node
    """

    def __init__(
        self,
        *,
        codec: PathCodec,
        shortcuts: Dict[str, str],
        value_shortcuts: Dict[str, str] | None = None,
        nodes_field: str = "cn",
        path_field: str = "p",
        data_field: str = "data",
        kp_field: str = "kp",
        pi_field: str = "pi",
    ):
        self.codec = codec
        self.separator = codec.separator
        self.shortcuts = shortcuts or {}
        self.inv_shortcuts = {v: k for k, v in self.shortcuts.items()}
        self.inv_value_shortcuts = {v: k for k, v in (value_shortcuts or {}).items()}

        self.nodes_field = nodes_field
        self.path_field = path_field
        self.data_field = data_field
        self.kp_field = kp_field
        self.pi_field = pi_field

    @classmethod
    async def create(
        cls,
        *,
        db,
        config: dict,
        mappings_path: str,
        mappings_content=None,
        coding_opts: Optional[Dict[str, Any]] = None,
    ):
        flattener = await CompositionFlattener.create(
            db=db,
            config=config,
            mappings_path=mappings_path,
            mappings_content=mappings_content,
            field_map=None,
            coding_opts=coding_opts,
        )
        return cls(
            codec=flattener.path_codec,
            shortcuts=flattener.shortcut_keys,
            value_shortcuts=flattener.shortcut_vals,
            nodes_field=flattener.cf_nodes,
            path_field=flattener.cf_path,
            data_field=flattener.cf_data,
            kp_field="kp",
            pi_field=flattener.cf_pi,  # typically "pi"
        )

    @classmethod
    def from_flattener(cls, flattener: CompositionFlattener) -> "CompositionUnflattener":
        """Build an unflattener wired to an already-initialized flattener."""
        return cls(
            codec=flattener.path_codec,
            shortcuts=flattener.shortcut_keys,
            value_shortcuts=flattener.shortcut_vals,
            nodes_field=flattener.cf_nodes,
            path_field=flattener.cf_path,
            data_field=flattener.cf_data,
            kp_field="kp",
            pi_field=flattener.cf_pi,
        )

    def _expand_key(self, key: str) -> str:
        return self.inv_shortcuts.get(key, key)

    @staticmethod
    def _direct_list_index(pi_val: Any) -> Optional[int]:
        """
        Returns the direct list index (pi[0]) only if it is >= 0.
        Your flattener uses -1 for "not a list element".
        """
        if isinstance(pi_val, (list, tuple)) and pi_val:
            try:
                idx = int(pi_val[0])
                return idx if idx >= 0 else None
            except Exception:
                return None
        return None

    def unflatten(self, base_doc: Dict[str, Any], *, node_path=None, node_instance=None) -> Dict[str, Any]:
        nodes = base_doc.get(self.nodes_field) or []
        if not isinstance(nodes, list):
            return {}

        normalized: List[Dict[str, Any]] = []
        for node in nodes:
            if not isinstance(node, dict):
                continue

            path_val = node.get(self.path_field)
            if not isinstance(path_val, str):
                continue

            parts, indices = node_identity(node, separator=self.separator, path_field=self.path_field, pi_field=self.pi_field)

            data = node.get(self.data_field) or {}
            if isinstance(data, dict):
                # expand shortcut keys back to full keys
                data = self._expand_stored_values(self.codec.expand_keys(data))

                # restore selector string from encoded archetype_node_id (int -> "openEHR-...")
                ani = data.get("archetype_node_id")
                if ani is not None:
                    data["archetype_node_id"] = self.codec._selector_from_code(ani)

            normalized.append(
                {
                    "path": path_val,
                    "parts": parts,
                    "data": data,
                    "kp": node.get(self.kp_field) or [],
                    "pi": indices,
                }
            )

        # Ensure parents exist before children
        normalized.sort(key=lambda n: len(n["parts"]))

        # A path identifies a template node, not an instance. Repeated
        # observations, events and reused sections require the complete pi
        # ancestry to select their parent.
        obj_by_instance: Dict[tuple, Any] = {}
        root_obj: Optional[Dict[str, Any]] = None
        attachment_positions = set()

        for n in normalized:
            parts = tuple(n["parts"])
            indices = tuple(n["pi"] or [-1] * len(parts))
            if len(indices) != len(parts):
                raise ValueError("Stored path and instance ancestry have different lengths")
            key = (parts, indices)
            if key in obj_by_instance:
                raise ValueError("Stored composition contains duplicate node instances")
            data_obj = dict(n["data"]) if isinstance(n["data"], dict) else {}
            obj_by_instance[key] = data_obj

            if len(parts) == 1:
                if root_obj is not None:
                    raise ValueError("Stored composition contains multiple roots")
                root_obj = data_obj
                continue

            parent_obj = obj_by_instance.get((parts[1:], indices[1:]))
            if not isinstance(parent_obj, dict):
                raise ValueError("Stored composition node has no matching parent instance")

            # kp includes embedded RM containers such as context/other_context.
            # Walk the entire chain before attaching the emitted child.
            key_path = n["kp"] if isinstance(n["kp"], list) else []
            if not key_path:
                raise ValueError("Stored composition child has no canonical key path")
            for attribute in key_path[:-1]:
                parent_obj = parent_obj.setdefault(self._expand_key(attribute), {})
                if not isinstance(parent_obj, dict):
                    raise ValueError("Stored key path conflicts with a scalar or collection")
            attr_name = self._expand_key(key_path[-1])
            idx = self._direct_list_index(indices)
            position = (id(parent_obj), attr_name, idx)
            if position in attachment_positions:
                raise ValueError("Stored nodes overwrite the same canonical attribute occurrence")
            attachment_positions.add(position)
            if idx is not None:
                container = parent_obj.setdefault(attr_name, [])
                if not isinstance(container, list):
                    raise ValueError("Stored list instance conflicts with a single attribute")
                while len(container) <= idx:
                    container.append({})
                container[idx] = data_obj
            else:
                parent_obj[attr_name] = data_obj

        if node_path is not None:
            parts, indices = node_identity(
                {self.path_field: node_path, self.pi_field: node_instance},
                separator=self.separator, path_field=self.path_field, pi_field=self.pi_field,
            )
            if (parts, indices) not in obj_by_instance:
                raise ValueError("Selected RM node is missing from the query snapshot")
            root_obj = obj_by_instance[(parts, indices)]
        return self._restore_rm_values(root_obj) if root_obj is not None else {}

    def _expand_stored_values(self, value: Any) -> Any:
        """Expand RM type tokens without rewriting identical clinical text."""
        if isinstance(value, list):
            return [self._expand_stored_values(item) for item in value]
        if not isinstance(value, dict):
            return value
        return {
            key: (
                self.inv_value_shortcuts.get(item, item)
                if key == "_type" and isinstance(item, str)
                else self._expand_stored_values(item)
            )
            for key, item in value.items()
        }

    def _restore_rm_values(self, value):
        """Restore canonical ID wrappers and UTC strings after BSON coercion."""
        if isinstance(value, list):
            return [self._restore_rm_values(item) for item in value]
        if not isinstance(value, dict):
            return value
        result = {key: self._restore_rm_values(item) for key, item in value.items()}
        details = result.get("archetype_details")
        if isinstance(details, dict):
            archetype_id = details.get("archetype_id")
            if isinstance(archetype_id, (str, int)):
                details["archetype_id"] = {"value": self.codec._selector_from_code(archetype_id)}
            elif isinstance(archetype_id, dict) and isinstance(archetype_id.get("value"), int):
                archetype_id["value"] = self.codec._selector_from_code(archetype_id["value"])
        original = result.pop("_rps_original_value", None)
        # The marker is written only for coerced temporal values. A configured
        # value shortcut may have abbreviated the RM type at this point.
        if original is not None:
            result["value"] = original
            return result
        scalar = result.get("value")
        if isinstance(scalar, datetime):
            if result.get("_type") == "DV_DATE":
                result["value"] = scalar.date().isoformat()
            elif result.get("_type") == "DV_DATE_TIME":
                utc = scalar.replace(tzinfo=timezone.utc) if scalar.tzinfo is None else scalar.astimezone(timezone.utc)
                result["value"] = utc.isoformat().replace("+00:00", "Z")
        return result
