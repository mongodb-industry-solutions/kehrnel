# src/kehrnel/api/compatibility/v1/aql/transformers/format_resolver.py
import re
from typing import Tuple, Dict, Optional

from .archetype_resolver import ArchetypeResolver
from kehrnel.engine.core.errors import KehrnelError
from kehrnel.engine.strategies.openehr.rps_dual.services.shortcuts_service import canonical_to_slim
from ..metadata_paths import version_commit_time_paths


def split_aql_path(aql_path: str) -> list[str]:
    """Split path steps without splitting a slash inside a bracket predicate."""
    parts: list[str] = []
    start = 0
    depth = 0
    quote: str | None = None
    for index, char in enumerate(aql_path):
        if char in {"'", '"'} and depth:
            quote = None if quote == char else char if quote is None else quote
        elif quote is None:
            if char == "[":
                depth += 1
            elif char == "]":
                depth -= 1
            elif char == "/" and depth == 0:
                parts.append(aql_path[start:index])
                start = index + 1
    parts.append(aql_path[start:])
    return parts


class FormatResolver:
    """
    Handles path resolution for both full-path and shortened-path formats.
    """

    def __init__(
        self,
        context_map: Dict[str, Dict],
        ehr_alias: str,
        composition_alias: str,
        schema_config: Dict[str, str],
        archetype_resolver: Optional[ArchetypeResolver] = None,
        shortcut_map: Optional[Dict[str, str]] = None,
        version_alias: Optional[str] = None,
    ):
        self.context_map = context_map
        self.ehr_alias = ehr_alias
        self.composition_alias = composition_alias
        self.version_alias = version_alias
        self.schema_config = schema_config
        self.format = schema_config.get('format', 'full')
        self.path_separator = schema_config.get("separator", ":") or ":"
        self.archetype_resolver = archetype_resolver
        self.shortcut_map = shortcut_map or {}
        self._translate_cache: Dict[str, Tuple[str, str]] = {}
        self._selector_codes_cache: Dict[str, list[str]] = {}
        self._context_selector_codes_cache: Dict[str, list[str]] = {}

    def _data_path(self, parts: list[str]) -> str:
        if not parts:
            return "data"
        path = ".".join(parts)
        if self.format == "shortened" and self.shortcut_map:
            path = canonical_to_slim(path, self.shortcut_map)
        return f"data.{path}" if path else "data"

    def _root_path_regex(self) -> str:
        return rf"^[^{re.escape(self.path_separator)}]+$"

    def _path_suffix_regex(self) -> str:
        escaped_sep = re.escape(self.path_separator)
        not_sep = f"[^{re.escape(self.path_separator)}]"
        return rf"(?:{escaped_sep}{not_sep}+)*$"

    def _split_selector_segment(self, segment: str) -> tuple[str, Optional[str]]:
        match = re.match(r"^([^\[\]]+)(?:\[(.+)\])?$", segment)
        if not match:
            return segment, None
        selector = match.group(2)
        if selector and "," in selector:
            selector = selector.split(",", 1)[0]
        if selector:
            selector = re.split(r"\s+AND\s+name/value\s*=", selector, maxsplit=1, flags=re.IGNORECASE)[0]
        if selector:
            selector = selector.strip().strip("'\"")
        return match.group(1), selector or None

    def _leaf_relative_parts(self, parts: list[str]) -> list[str]:
        normalized = [self._split_selector_segment(part) for part in parts]
        last_selector_idx = -1
        for idx, (_, selector) in enumerate(normalized):
            if selector:
                last_selector_idx = idx
        tail = normalized[last_selector_idx + 1 :] if last_selector_idx >= 0 else normalized
        return [base for base, _ in tail if base]

    def _selector_tokens(self, parts: list[str]) -> list[str]:
        return [selector for _, selector in (self._split_selector_segment(part) for part in parts) if selector]

    async def name_predicates(self, aql_path: str) -> list[dict[str, str]]:
        predicates: list[dict[str, str]] = []
        for segment in split_aql_path(aql_path)[1:]:
            match = re.fullmatch(r"[^\[\]]+\[([^,\]\s]+)\s+AND\s+name/value\s*=\s*'((?:[^']|'')*)'\]", segment, flags=re.IGNORECASE)
            if not match:
                match = re.fullmatch(r"[^\[\]]+\[([^,\]\s]+)\s*,\s*'((?:[^']|'')*)'\]", segment)
            if not match:
                if "name/value" in segment or ("," in segment and "[" in segment):
                    raise KehrnelError(
                        code="AQL_PATH_PREDICATE_UNSUPPORTED", status=422,
                        message="The named AQL path predicate is not supported in this form.",
                    )
                continue
            selector, name = match.groups()
            code = await self._selector_to_code(selector)
            if code is None:
                raise KehrnelError(
                    code="UNRESOLVED_AQL_PATH", status=400,
                    message="Unable to resolve named archetype selector in AQL path.",
                )
            predicates.append({"code": code, "name": name.replace("''", "'")})
        return predicates

    async def _selector_to_code(self, selector: str) -> Optional[str]:
        if not selector or not self.archetype_resolver:
            return None
        if selector.startswith("at"):
            code = await self.archetype_resolver.get_at_code(selector)
            return str(code) if code is not None else None
        if selector.startswith("openEHR-"):
            code = await self.archetype_resolver.get_archetype_code(selector)
            return str(code) if code is not None else None
        return None

    async def get_selector_codes(self, aql_path: str) -> list[str]:
        if not isinstance(aql_path, str) or "/" not in aql_path:
            return []
        if aql_path in self._selector_codes_cache:
            return list(self._selector_codes_cache[aql_path])

        parts = split_aql_path(aql_path)[1:]
        selector_codes: list[str] = []
        for selector in self._selector_tokens(parts):
            code = await self._selector_to_code(selector)
            if code is None:
                self._selector_codes_cache[aql_path] = []
                return []
            selector_codes.append(code)
        self._selector_codes_cache[aql_path] = list(selector_codes)
        return selector_codes

    async def _context_selector_codes(self, variable_alias: str) -> list[str]:
        if not self.archetype_resolver:
            return []
        if variable_alias in self._context_selector_codes_cache:
            return list(self._context_selector_codes_cache[variable_alias])

        codes: list[str] = []
        visited: set[str] = set()
        current_alias = variable_alias

        while current_alias and current_alias not in visited:
            visited.add(current_alias)
            ctx = self.context_map.get(current_alias) or {}
            archetype_id = ctx.get("archetype_id")
            if archetype_id:
                code = await self.archetype_resolver.get_archetype_code(archetype_id)
                if code is not None:
                    codes.append(str(code))
            parent_alias = ctx.get("parent")
            if not parent_alias or parent_alias == self.ehr_alias:
                break
            current_alias = parent_alias

        codes.reverse()
        self._context_selector_codes_cache[variable_alias] = list(codes)
        return codes

    async def _selector_chain_pattern(self, variable_alias: str, parts: list[str]) -> Optional[str]:
        if not self.archetype_resolver:
            return None

        selector_codes: list[str] = []
        for part in parts:
            _, selector = self._split_selector_segment(part)
            if not selector:
                continue
            code = await self._selector_to_code(selector)
            if code is None:
                return None
            selector_codes.append(code)

        context_codes = await self._context_selector_codes(variable_alias)
        chain = [*context_codes, *selector_codes]
        if not chain:
            return None

        escaped = re.escape(self.path_separator).join(re.escape(token) for token in reversed(chain))
        return rf"^{escaped}{self._path_suffix_regex()}"

    def resolve_document_field(self, aql_path: str) -> Optional[str]:
        """
        Return the top-level stored field for AQL paths that map to document metadata
        rather than locatable nodes.
        """
        if not isinstance(aql_path, str):
            return None

        document_paths = {
            f"{self.composition_alias}/uid/value": self.schema_config.get("comp_id", "comp_id"),
            f"{self.composition_alias}/archetype_details/template_id/value": self.schema_config.get("template_id", "tid"),
        }
        if self.version_alias:
            time_field = (
                self.schema_config.get("time_committed")
                or self.schema_config.get("sort_time")
                or "time_c"
            )
            for path in version_commit_time_paths(self.version_alias):
                document_paths[path] = time_field
        return document_paths.get(aql_path)

    async def translate_aql_path(self, aql_path: str) -> Tuple[str, str]:
        """
        Translates AQL path based on the detected format.
        
        For full format: Returns (p_regex, data_path) for cn array filtering
        For shortened format: Returns (None, direct_path) for direct field access
        """
        cached = self._translate_cache.get(aql_path)
        if cached is not None:
            return cached

        document_field = self.resolve_document_field(aql_path)
        if document_field:
            resolved = (None, document_field)
        elif self.format == 'shortened':
            resolved = await self._translate_shortened_path(aql_path)
        else:
            resolved = self._translate_full_path(aql_path)
        self._translate_cache[aql_path] = resolved
        return resolved

    async def _translate_shortened_path(self, aql_path: str) -> Tuple[str, str]:
        """
        Translates AQL path for shortened format.
        Shortened format can have either:
        1. cn array with short p paths (like p:'7')
        2. Direct nested structure
        """
        parts = split_aql_path(aql_path)[1:]  # remove variable alias
        variable_alias = split_aql_path(aql_path)[0]
        
        # Handle variable-specific path mapping dynamically
        # Check if any part contains archetype references (AT codes like [at0001] or full archetype IDs like [openEHR-EHR-CLUSTER.name.v0])
        has_archetype_refs = any(
            selector and (re.fullmatch(r"at\d+", selector) or selector.startswith("openEHR-"))
            for _, selector in (self._split_selector_segment(part) for part in parts)
        )
        

        
        # Handle archetype references FIRST, regardless of variable type
        if has_archetype_refs:
            leaf_relative_parts = self._leaf_relative_parts(parts)
            leaf_relative_data_path = self._data_path(leaf_relative_parts)

            # Check if we can resolve this as a nested archetype path
            if self.archetype_resolver:
                normalized_parts = [
                    f"{base}[{selector}]" if selector else base
                    for base, selector in (self._split_selector_segment(part) for part in parts)
                ]
                nested_pattern = await self.archetype_resolver.resolve_nested_path_to_p_pattern(
                    variable_alias, normalized_parts, self.context_map
                )

                if nested_pattern:
                    return nested_pattern, leaf_relative_data_path

                selector_pattern = await self._selector_chain_pattern(variable_alias, parts)
                if selector_pattern:
                    return selector_pattern, leaf_relative_data_path

                selectors = self._selector_tokens(parts)
                # A valid fixed selector absent from the active dictionary
                # denotes an absent node. Optional projections must stay null,
                # rather than fail the whole composition row or match its root.
                if selectors and all(
                    re.fullmatch(r"at\d+|openEHR-[A-Z_]+-[A-Z_]+\.[A-Za-z0-9_-]+\.v\d+(?:\.\d+)*", token)
                    for token in selectors
                ) and any([await self._selector_to_code(token) is None for token in selectors]):
                    return r"(?!)", leaf_relative_data_path
                raise KehrnelError(
                    code="UNRESOLVED_AQL_PATH",
                    status=400,
                    message=(
                        f"Unable to resolve archetyped AQL path '{aql_path}' against the active shortened-path "
                        "dictionary. Returning a composition-root projection here would yield false nulls."
                    ),
                    details={
                        "aql_path": aql_path,
                        "selectors": selectors,
                        "format": self.format,
                    },
                )
            else:
                # No archetype resolver available - return None to indicate direct field access
                return None, leaf_relative_data_path

        # AFTER archetype handling, check for composition-specific simple paths
        if variable_alias == self.composition_alias:
            # For composition-level paths like c/uid/value, c/name/value
            # In shortened format, some fields are at document root, others in cn array
            if len(parts) >= 1:
                if parts == ["uid", "value"]:
                    # Composition UID is stored as comp_id at document root level
                    return None, "comp_id"  # Direct field access from document root
                elif parts[0] == "name":
                    # Get dynamic composition p-pattern
                    comp_pattern = await self._get_composition_p_pattern()
                    return comp_pattern, self._data_path(parts)
                elif parts[0] == "archetype_node_id":
                    comp_pattern = await self._get_composition_p_pattern()
                    return comp_pattern, self._data_path(["archetype_node_id"])
                else:
                    # For other composition-level fields WITHOUT archetype references
                    data_path = self._data_path(parts)
                    comp_pattern = await self._get_composition_p_pattern()
                    return comp_pattern, data_path
            else:
                # Just the composition itself
                comp_pattern = await self._get_composition_p_pattern()
                return comp_pattern, "data"
        else:
            # Generic path handling for all other variables
            if len(parts) > 0:
                if parts[0] == "time":
                    data_path = self._data_path(parts)
                elif parts[0] == "other_participations":
                    data_path = self._data_path(parts)
                elif parts[0] == "description":
                    # Handle description paths
                    desc_parts = parts[1:]  # Skip 'description'
                    if desc_parts and desc_parts[0].startswith("["):
                        # Handle description[at0017]/items/...
                        desc_path = self._handle_description_path(desc_parts)
                        data_path = f"data.description.{desc_path}"
                    else:
                        data_path = self._data_path(["description", *desc_parts])
                elif parts[0] == "ism_transition":
                    data_path = self._data_path(parts)
                elif parts[0] == "archetype_node_id":
                    data_path = self._data_path(parts)
                else:
                    data_path = self._data_path(parts)
            else:
                data_path = "data"
        
        # For shortened format with cn array, we need to return a p regex pattern
        # This will be used to filter the cn array elements
        if variable_alias == self.composition_alias:
            comp_pattern = await self._get_composition_p_pattern()
            return comp_pattern, data_path  # Already handled above
        else:
            # Use dynamic archetype resolution
            if self.archetype_resolver:
                p_pattern = await self.archetype_resolver.resolve_variable_to_p_pattern(
                    variable_alias, self.context_map
                )

                # A property of the bound locatable belongs to the node whose
                # leaf-first path STARTS with its whole code. An unanchored code
                # also matches descendants (and e.g. code 14 for code 4), making
                # negative/name predicates true on the wrong RM object.
                if p_pattern is not None:
                    p_pattern = f"^{re.escape(p_pattern)}{self._path_suffix_regex()}"
                return p_pattern, data_path
            else:
                # Fallback if no archetype resolver available
                return None, data_path
    
    async def _get_composition_p_pattern(self) -> str:
        """
        Get the p-pattern for composition dynamically or fallback to default.
        """
        if self.archetype_resolver:
            pattern = await self.archetype_resolver.resolve_composition_p_pattern(
                self.composition_alias, self.context_map
            )
            if pattern and not any(ch in pattern for ch in "^$[]()\\?+*{}|"):
                return f"^{re.escape(pattern)}$"
            return pattern
        else:
            return self._root_path_regex()
    
    def _handle_description_path(self, desc_parts: list) -> str:
        """
        Handle description path navigation for shortened format.
        """
        if not desc_parts:
            return "items"
            
        result_parts = []
        i = 0
        
        while i < len(desc_parts):
            part = desc_parts[i]
            
            if part.startswith("[") and part.endswith("]"):
                # Skip archetype node references like [at0017]
                i += 1
                continue
            elif part == "items":
                result_parts.append("items")
                # Check if next part is an archetype reference
                if i + 1 < len(desc_parts) and desc_parts[i + 1].startswith("["):
                    archetype_ref = desc_parts[i + 1]
                    # Map archetype references to indices
                    if "[openEHR-EHR-CLUSTER.medication.v2]" in archetype_ref:
                        result_parts.append("1")  # Index for medication cluster
                    elif "[at0132]" in archetype_ref:
                        result_parts.append("0")  # Index for name element
                    elif "[at0150]" in archetype_ref:
                        result_parts.append("1")  # Index for batch element
                    elif "[at0003]" in archetype_ref:
                        result_parts.append("2")  # Index for expiry element
                    else:
                        result_parts.append("0")  # Default index
                    i += 2  # Skip both 'items' and archetype reference
                    continue
                else:
                    i += 1
            else:
                result_parts.append(part)
                i += 1
        
        return ".".join(result_parts)

    def _translate_full_path(self, aql_path: str) -> Tuple[str, str]:
        """
        Original translation logic for full format.
        """
        variable_alias = split_aql_path(aql_path)[0]
        parts = split_aql_path(aql_path)[1:]  # remove variable alias
        
        # Handle composition-level paths specially
        if variable_alias == self.composition_alias:
            # For composition-level paths like c/uid/value, c/name/value
            # We need to find the root composition element in cn array
            # The root composition typically has p matching the template archetype ID
            if len(parts) >= 1:
                if parts == ["uid", "value"]:
                    # Look for root composition in cn array - match any composition p-value
                    return "^\\d+$", "data.uid.value"
                elif parts[0] == "name":
                    return "^\\d+$", "data.name.value"
                elif parts[0] == "archetype_node_id":
                    return "^\\d+$", "data.archetype_node_id"
                else:
                    # For other composition-level fields
                    data_path = "data." + ".".join(parts)
                    return "^\\d+$", data_path
            else:
                # Just the composition itself
                return "^\\d+$", "data"
        
        # Handle other variable paths
        p_parts = []
        data_parts = ["data"]

        for part in parts:
            _base, selector = self._split_selector_segment(part)
            if selector:
                # This is a node identifier like 'items[at0001]'
                p_parts.append(selector)
            else:
                # This is part of the path within the data object
                data_parts.append(part)
        
        p_regex = "/".join(reversed(p_parts)) if p_parts else ""
        
        # Handle simple paths like `med_ac/time` which implies `time.value`
        if len(data_parts) == 2 and data_parts[1] in ["time"]:
            data_parts.append('value')
        
        return p_regex, ".".join(data_parts)

    def _build_items_path(self, parts: list) -> str:
        """
        Builds path for items array access in shortened format.
        """
        # This is a simplified approach - in production you'd want more sophisticated mapping
        return f"data.{'.'.join(parts)}"

    def _map_to_content_structure(self, parts: list) -> str:
        """
        Maps archetype aliases to their structure in shortened format.
        Based on the compositionShortenPath.json structure.
        """
        # For the shortened format, we need to navigate the content structure
        if not parts:
            return "data"
        
        first_part = parts[0]
        
        # Based on the JSON structure provided, map paths appropriately
        if first_part == "items":
            # Handle items arrays using generic approach
            return f"data.{'.'.join(parts)}"
        elif first_part == "time":
            return "data.time.value"
        elif first_part == "other_participations":
            return f"data.{'.'.join(parts)}"
        elif first_part == "description":
            return f"data.{'.'.join(parts)}"
        elif first_part == "ism_transition":
            return f"data.{'.'.join(parts)}"
        else:
            # Default mapping
            return f"data.{'.'.join(parts)}"

    def _convert_archetype_refs(self, parts: list) -> list:
        """
        Converts archetype node references to array indices or field names.
        """
        converted = []
        for part in parts:
            match = re.match(r"(.+)\[(.+)\]", part)
            if match:
                # Convert archetype references to indices or field access
                field_name = match.group(1)
                archetype_code = match.group(2)
                
                # For now, use field name and handle archetype filtering later
                converted.append(field_name)
                # You could add logic here to map specific archetype codes to indices
            else:
                converted.append(part)
        
        return converted

    def _handle_items_array(self, parts: list) -> str:
        """
        Handle items array access for shortened format.
        Based on the structure in compositionShortenPath.json
        """
        # For admin_salut cluster navigation
        if len(parts) >= 3:
            # Pattern: items[at0007]/items[at0014]/...
            # This maps to context.other_context.items[].items[]
            remaining_path = []
            item_index = 0
            
            for i, part in enumerate(parts):
                match = re.match(r"items\[(.+)\]", part)
                if match:
                    archetype_code = match.group(1)
                    
                    # Map specific archetype codes to array indices
                    if archetype_code == "at0007":  # Publishing institution
                        remaining_path.append("items")
                        remaining_path.append("3")  # Index 3 based on JSON structure
                    elif archetype_code == "at0014":  # Publishing centre
                        remaining_path.append("items")
                        remaining_path.append("0")  # Index 0 within that cluster
                    elif archetype_code == "at0010":  # Custodial institution  
                        remaining_path.append("items")
                        remaining_path.append("4")  # Index 4 based on JSON structure
                    elif archetype_code == "at0017":  # Custodial centre
                        remaining_path.append("items") 
                        remaining_path.append("0")  # Index 0 within that cluster
                    else:
                        # Default handling
                        remaining_path.append("items")
                        remaining_path.append(str(item_index))
                        item_index += 1
                else:
                    # Non-archetype parts (like 'value', 'defining_code', etc.)
                    remaining_path.append(part)
            
        return f"data.{'.'.join(parts)}"

    def build_full_path_regex(self, variable: str) -> str:
        """
        Builds path regex - only used for full format.
        """
        if self.format == 'shortened':
            return None  # Not used in shortened format
            
        if variable not in self.context_map:
            raise ValueError(f"Unknown variable alias '{variable}' in query.")
        
        # Get the target archetype for this variable
        target_archetype = self.context_map[variable].get('archetype_id')
        if not target_archetype:
            return ".*"
            
        # Get the composition archetype using dynamic alias
        comp_archetype = self.context_map.get(self.composition_alias, {}).get('archetype_id')
        if not comp_archetype:
            return f"^{re.escape(target_archetype)}.*"
            
        # Build the regex pattern: ^target_archetype(?:/[^/]+)*/composition_archetype$
        target_escaped = re.escape(target_archetype)
        comp_escaped = re.escape(comp_archetype)
        
        return f"^{target_escaped}(?:/[^/]+)*/{comp_escaped}$"

    def combine_path_regex(self, base_regex: str, path_prefix: str) -> str:
        """Combines base path regex with specific path prefix - only for full format."""
        if self.format == 'shortened':
            return None
            
        if path_prefix and base_regex and base_regex.startswith("^"):
            # Remove trailing slash from path_prefix to avoid double slashes
            clean_prefix = path_prefix.rstrip('/')
            # Only replace the first ^ to avoid corrupting character classes like [^/]
            return f"^{clean_prefix}/" + base_regex[1:]
        else:
            return base_regex

    def map_ehr_path_to_field(self, field_path: str) -> str:
        """
        Maps EHR-level field paths to MongoDB field names.
        Same for both formats.
        """
        if field_path == "ehr_id/value":
            return "ehr_id"
        # Add more EHR field mappings as needed
        return field_path.replace('/', '.')

    def resolve_path_to_mongo_field(self, path: str) -> str:
        """
        Resolves an AQL path to a MongoDB field reference.
        Handles both formats appropriately.
        """
        if not path:
            return ""
            
        if "/" in path:
            parts = path.split("/")
            alias = parts[0]
            
            if alias == self.ehr_alias:
                # EHR field mapping - same for both formats
                field_path = "/".join(parts[1:])
                mapped_field = self.map_ehr_path_to_field(field_path)
                return f"${mapped_field}"
            elif alias == self.composition_alias:
                # Composition field mapping
                field_path = "/".join(parts[1:])
                
                if self.format == 'shortened':
                    # Direct field access for shortened format
                    return f"${field_path.replace('/', '.')}"
                else:
                    # cn array access for full format
                    return f"$cn.{self.schema_config['data_field']}.{field_path.replace('/', '.')}"
        
        return f"${path}"
